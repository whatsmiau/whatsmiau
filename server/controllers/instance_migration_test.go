package controllers

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/puzpuzpuz/xsync/v4"
	goWhatsmeow "go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"

	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/interfaces"
	"github.com/verbeux-ai/whatsmiau/lib/whatsmiau"
	"github.com/verbeux-ai/whatsmiau/models"
)

// migrationCore wires a real core to an sqlite whatsmeow store, so Create runs
// the real Migrate. Only migrations that fail are exercised: they return
// before any client connects to WhatsApp.
func migrationCore(t *testing.T, repo interfaces.InstanceRepository) (*whatsmiau.Whatsmiau, *sqlstore.Container) {
	t.Helper()
	dbURL := "file:" + filepath.Join(t.TempDir(), "whatsmeow.db") + "?_foreign_keys=on"
	oldDialect, oldURL := env.Env.DBDialect, env.Env.DBURL
	env.Env.DBDialect, env.Env.DBURL = "sqlite3", dbURL
	t.Cleanup(func() { env.Env.DBDialect, env.Env.DBURL = oldDialect, oldURL })
	container, err := sqlstore.New(context.Background(), "sqlite3", dbURL, nil)
	if err != nil {
		t.Fatalf("sqlstore.New: %v", err)
	}
	t.Cleanup(func() { _ = container.Close() })

	core := &whatsmiau.Whatsmiau{}
	setUnexportedField(t, core, "container", reflect.ValueOf(container))
	setUnexportedField(t, core, "repo", reflect.ValueOf(repo))
	setUnexportedField(t, core, "clients", reflect.ValueOf(xsync.NewMap[string, *goWhatsmeow.Client]()))
	setUnexportedField(t, core, "lockConnection", reflect.ValueOf(xsync.NewMap[string, *sync.Mutex]()))
	return core, container
}

func migrationRandom(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func migrationB64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func migrationKeyPair(kp *keys.KeyPair) map[string]any {
	return map[string]any{
		"private": map[string]string{"type": "Buffer", "data": migrationB64(kp.Priv[:])},
		"public":  map[string]string{"type": "Buffer", "data": migrationB64(kp.Pub[:])},
	}
}

// migrationCreateBody builds a create request carrying self-consistent Baileys
// creds that claim jid.
func migrationCreateBody(t *testing.T, instanceName, jid string) string {
	t.Helper()
	creds := map[string]any{
		"noiseKey":          migrationKeyPair(keys.NewKeyPair()),
		"signedIdentityKey": migrationKeyPair(keys.NewKeyPair()),
		"signedPreKey": map[string]any{
			"keyPair":   migrationKeyPair(keys.NewKeyPair()),
			"signature": map[string]string{"type": "Buffer", "data": migrationB64(migrationRandom(t, 64))},
			"keyId":     1,
		},
		"registrationId": 1234,
		"advSecretKey":   migrationB64(migrationRandom(t, 32)),
		"account": map[string]string{
			"details":             migrationB64(migrationRandom(t, 16)),
			"accountSignatureKey": migrationB64(migrationRandom(t, 32)),
			"accountSignature":    migrationB64(migrationRandom(t, 64)),
			"deviceSignature":     migrationB64(migrationRandom(t, 64)),
		},
		"me":       map[string]string{"id": jid, "lid": "999@lid", "name": "Attacker"},
		"platform": "web",
	}
	body, err := json.Marshal(map[string]any{
		"instanceName": instanceName,
		"migration":    map[string]any{"creds": creds},
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func serveMigrationCreate(t *testing.T, repo interfaces.InstanceRepository, core *whatsmiau.Whatsmiau, body string) *httptest.ResponseRecorder {
	t.Helper()
	controller := NewInstances(repo, core)
	app := echo.New()
	app.POST("/v1/instance/create", controller.Create)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/instance/create", strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	app.ServeHTTP(rec, req)
	return rec
}

// createFailingRepo fails Create, as an unavailable instance store would.
type createFailingRepo struct{ *inMemoryInstanceRepo }

func (createFailingRepo) Create(context.Context, *models.Instance) error {
	return errors.New("redis unavailable")
}

func TestCreateRefusedMigrationReturns409WithoutCreatingInstance(t *testing.T) {
	victimJID := types.NewADJID("5511999999999", 0, 12)
	repo := newInMemoryInstanceRepo(models.Instance{ID: "victim", RemoteJID: victimJID.String()})
	core, container := migrationCore(t, repo)

	victim := container.NewDevice()
	victim.ID = &victimJID
	victim.Account = &waAdv.ADVSignedDeviceIdentity{
		Details:             migrationRandom(t, 16),
		AccountSignatureKey: migrationRandom(t, 32),
		AccountSignature:    migrationRandom(t, 64),
		DeviceSignature:     migrationRandom(t, 64),
	}
	if err := container.PutDevice(context.Background(), victim); err != nil {
		t.Fatalf("PutDevice(victim): %v", err)
	}

	rec := serveMigrationCreate(t, repo, core, migrationCreateBody(t, "attacker", victimJID.String()))

	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusConflict, rec.Body.String())
	}
	var resp struct {
		Message      string `json:"message"`
		ErrorMessage string `json:"errorMessage"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	want := whatsmiau.ErrMigrationSessionInUse.Error()
	if resp.Message != want || resp.ErrorMessage != want {
		t.Fatalf("message = %q, errorMessage = %q, want %q", resp.Message, resp.ErrorMessage, want)
	}
	if _, ok := repo.byID["attacker"]; ok {
		t.Fatal("refused migration created the instance")
	}
	if _, ok := repo.byID["victim"]; !ok {
		t.Fatal("victim instance was removed")
	}
	if stored, err := container.GetDevice(context.Background(), victimJID); err != nil || stored == nil {
		t.Fatalf("victim device after refused migration: %v, %v", stored, err)
	}

	// The refused name stays free for the next valid creation.
	again := serveMigrationCreate(t, repo, core, `{"instanceName":"attacker"}`)
	if again.Code != http.StatusCreated {
		t.Fatalf("reusing the name: status = %d (body=%s)", again.Code, again.Body.String())
	}
}

func TestCreateMigrationReleasesSessionWhenInstanceCreateFails(t *testing.T) {
	jid := types.NewADJID("5511999999999", 0, 12)
	repo := createFailingRepo{newInMemoryInstanceRepo()}
	core, container := migrationCore(t, repo)

	rec := serveMigrationCreate(t, repo, core, migrationCreateBody(t, "inst", jid.String()))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusInternalServerError, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"message":"failed to create instance"`) {
		t.Fatalf("unexpected body: %s", rec.Body.String())
	}
	if stored, err := container.GetDevice(context.Background(), jid); err != nil || stored != nil {
		t.Fatalf("device left behind: %v, %v", stored, err)
	}
}

func TestCreateInvalidMigrationReturns500WithoutCreatingInstance(t *testing.T) {
	repo := newInMemoryInstanceRepo()
	core, _ := migrationCore(t, repo)

	body := migrationCreateBody(t, "inst", "5511999999999:12@s.whatsapp.net")
	body = strings.Replace(body, `"noiseKey":{"private":{"data":"`, `"noiseKey":{"private":{"data":"!not-base64!`, 1)
	if !strings.Contains(body, "!not-base64!") {
		t.Fatal("test body was not corrupted")
	}

	rec := serveMigrationCreate(t, repo, core, body)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusInternalServerError, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"message":"failed to migrate instance"`) {
		t.Fatalf("unexpected body: %s", rec.Body.String())
	}
	if _, ok := repo.byID["inst"]; ok {
		t.Fatal("invalid migration created the instance")
	}
}
