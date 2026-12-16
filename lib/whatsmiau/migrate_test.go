package whatsmiau

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"

	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/server/dto"
)

type migrateTestRepo struct {
	byID map[string]models.Instance
}

func (r *migrateTestRepo) Create(_ context.Context, instance *models.Instance) error {
	r.byID[instance.ID] = *instance
	return nil
}

func (r *migrateTestRepo) List(_ context.Context, id string) ([]models.Instance, error) {
	if id != "" {
		inst, ok := r.byID[id]
		if !ok {
			return nil, nil
		}
		return []models.Instance{inst}, nil
	}
	out := make([]models.Instance, 0, len(r.byID))
	for _, inst := range r.byID {
		out = append(out, inst)
	}
	return out, nil
}

func (r *migrateTestRepo) Update(_ context.Context, id string, instance *models.Instance) (*models.Instance, error) {
	old, ok := r.byID[id]
	if !ok {
		return nil, errors.New("not found")
	}
	if instance.RemoteJID != "" {
		old.RemoteJID = instance.RemoteJID
	}
	r.byID[id] = old
	return &old, nil
}

func (r *migrateTestRepo) Delete(_ context.Context, id string) error {
	delete(r.byID, id)
	return nil
}

type migrateTestEnv struct {
	s    *Whatsmiau
	repo *migrateTestRepo
	db   *sql.DB
}

func newMigrateTestEnv(t *testing.T, instances ...models.Instance) *migrateTestEnv {
	t.Helper()
	ctx := context.Background()

	dbURL := "file:" + filepath.Join(t.TempDir(), "whatsmeow.db") + "?_foreign_keys=on"
	oldDialect, oldURL := env.Env.DBDialect, env.Env.DBURL
	env.Env.DBDialect, env.Env.DBURL = "sqlite3", dbURL
	t.Cleanup(func() { env.Env.DBDialect, env.Env.DBURL = oldDialect, oldURL })

	container, err := sqlstore.New(ctx, "sqlite3", dbURL, nil)
	if err != nil {
		t.Fatalf("sqlstore.New: %v", err)
	}
	t.Cleanup(func() { _ = container.Close() })

	db, err := sql.Open("sqlite3", dbURL)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	repo := &migrateTestRepo{byID: map[string]models.Instance{}}
	for _, inst := range instances {
		repo.byID[inst.ID] = inst
	}

	return &migrateTestEnv{
		s: &Whatsmiau{
			container:      container,
			repo:           repo,
			clients:        xsync.NewMap[string, *whatsmeow.Client](),
			lockConnection: xsync.NewMap[string, *sync.Mutex](),
		},
		repo: repo,
		db:   db,
	}
}

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

// saveVictimDevice stores a paired device for jid, as the pairing flow would.
func (e *migrateTestEnv) saveVictimDevice(t *testing.T, jid types.JID) *store.Device {
	t.Helper()
	device := e.s.container.NewDevice()
	device.ID = &jid
	device.LID = types.NewJID("111111111111111", types.HiddenUserServer)
	device.PushName = "Victim"
	device.Platform = "android"
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details:             randomBytes(t, 16),
		AccountSignatureKey: randomBytes(t, 32),
		AccountSignature:    randomBytes(t, 64),
		DeviceSignature:     randomBytes(t, 64),
	}
	if err := e.s.container.PutDevice(context.Background(), device); err != nil {
		t.Fatalf("PutDevice(victim): %v", err)
	}
	if _, err := e.db.Exec("INSERT INTO whatsmeow_pre_keys (jid, key_id, key, uploaded) VALUES ($1, $2, $3, $4)", jid.String(), 1, randomBytes(t, 32), true); err != nil {
		t.Fatalf("insert victim pre-key: %v", err)
	}
	return device
}

func (e *migrateTestEnv) preKeyCount(t *testing.T, jid string) int {
	t.Helper()
	var n int
	if err := e.db.QueryRow("SELECT COUNT(*) FROM whatsmeow_pre_keys WHERE jid=$1", jid).Scan(&n); err != nil {
		t.Fatalf("count pre-keys: %v", err)
	}
	return n
}

func buffer(b []byte) baileysBuffer {
	return baileysBuffer{Type: "Buffer", Data: base64.StdEncoding.EncodeToString(b)}
}

func keyPairJSON(kp *keys.KeyPair) baileysKeyPair {
	return baileysKeyPair{Private: buffer(kp.Priv[:]), Public: buffer(kp.Pub[:])}
}

// attackerCreds builds self-consistent Baileys creds (keys generated locally)
// that claim the given JID, which is all an attacker can produce.
func attackerCreds(t *testing.T, jid, lid string) json.RawMessage {
	t.Helper()
	creds := baileysCreds{
		NoiseKey:          keyPairJSON(keys.NewKeyPair()),
		SignedIdentityKey: keyPairJSON(keys.NewKeyPair()),
		SignedPreKey: baileysSignedPreKey{
			KeyPair:   keyPairJSON(keys.NewKeyPair()),
			Signature: buffer(randomBytes(t, 64)),
			KeyID:     1,
		},
		RegistrationID: 1234,
		AdvSecretKey:   base64.StdEncoding.EncodeToString(randomBytes(t, 32)),
		Account: baileysAccount{
			Details:             base64.StdEncoding.EncodeToString(randomBytes(t, 16)),
			AccountSignatureKey: base64.StdEncoding.EncodeToString(randomBytes(t, 32)),
			AccountSignature:    base64.StdEncoding.EncodeToString(randomBytes(t, 64)),
			DeviceSignature:     base64.StdEncoding.EncodeToString(randomBytes(t, 64)),
		},
		Platform: "web",
	}
	creds.Me.ID = jid
	creds.Me.LID = lid
	creds.Me.Name = "Attacker"
	raw, err := json.Marshal(creds)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func attackerPreKeys(t *testing.T) []dto.MigrationPreKey {
	t.Helper()
	pks := make([]dto.MigrationPreKey, 0, 3)
	for id := uint32(1); id <= 3; id++ {
		pks = append(pks, dto.MigrationPreKey{KeyID: id, Private: dto.MigrationBuffer{Type: "Buffer", Data: base64.StdEncoding.EncodeToString(randomBytes(t, 32))}})
	}
	return pks
}

func TestMigrateRefusesJIDOfAnotherInstancesDevice(t *testing.T) {
	victimJID := types.NewADJID("5511999999999", 0, 12)
	e := newMigrateTestEnv(t,
		models.Instance{ID: "victim", RemoteJID: victimJID.String()},
		models.Instance{ID: "attacker"},
	)
	victim := e.saveVictimDevice(t, victimJID)

	_, err := e.s.Migrate(context.Background(), "attacker", attackerCreds(t, victimJID.String(), "999@lid"), attackerPreKeys(t))
	if !errors.Is(err, ErrMigrationSessionInUse) {
		t.Fatalf("Migrate error = %v, want ErrMigrationSessionInUse", err)
	}

	stored, err := e.s.container.GetDevice(context.Background(), victimJID)
	if err != nil || stored == nil {
		t.Fatalf("victim device after refused migration: %v, %v", stored, err)
	}
	if *stored.NoiseKey.Priv != *victim.NoiseKey.Priv || *stored.IdentityKey.Priv != *victim.IdentityKey.Priv {
		t.Fatal("victim keys changed")
	}
	if stored.LID != victim.LID || stored.PushName != victim.PushName || stored.Platform != victim.Platform {
		t.Fatalf("victim row changed: lid=%s push=%q platform=%q", stored.LID, stored.PushName, stored.Platform)
	}
	if n := e.preKeyCount(t, victimJID.String()); n != 1 {
		t.Fatalf("victim pre-keys = %d, want 1 (none injected)", n)
	}
	if got := e.repo.byID["attacker"].RemoteJID; got != "" {
		t.Fatalf("attacker remoteJID = %q, want empty", got)
	}
	if _, ok := e.s.clients.Load("attacker"); ok {
		t.Fatal("a client was stored for the refused migration")
	}
}

func TestMigrateRefusesRemoteJIDHeldByAnotherInstance(t *testing.T) {
	// The holder logged out: its device row is gone but its remoteJID stays,
	// and Restart would load whatever device has that JID.
	jid := types.NewADJID("5511999999999", 0, 12)
	e := newMigrateTestEnv(t,
		models.Instance{ID: "holder", RemoteJID: jid.String()},
		models.Instance{ID: "attacker"},
	)

	_, err := e.s.Migrate(context.Background(), "attacker", attackerCreds(t, jid.String(), "999@lid"), attackerPreKeys(t))
	if !errors.Is(err, ErrMigrationSessionInUse) {
		t.Fatalf("Migrate error = %v, want ErrMigrationSessionInUse", err)
	}
	if stored, err := e.s.container.GetDevice(context.Background(), jid); err != nil || stored != nil {
		t.Fatalf("device row created for refused migration: %v, %v", stored, err)
	}
	if n := e.preKeyCount(t, jid.String()); n != 0 {
		t.Fatalf("pre-keys = %d, want 0", n)
	}
}

func TestMigrateRefusesEquivalentJIDSpelling(t *testing.T) {
	// "user.0:12" parses to the same JID as "user:12".
	jid := types.NewADJID("5511999999999", 0, 12)
	e := newMigrateTestEnv(t, models.Instance{ID: "victim", RemoteJID: jid.String()}, models.Instance{ID: "attacker"})
	e.saveVictimDevice(t, jid)

	_, err := e.s.Migrate(context.Background(), "attacker", attackerCreds(t, "5511999999999.0:12@s.whatsapp.net", "999@lid"), nil)
	if !errors.Is(err, ErrMigrationSessionInUse) {
		t.Fatalf("Migrate error = %v, want ErrMigrationSessionInUse", err)
	}
}

func TestClaimMigratedDeviceStoresFreeJID(t *testing.T) {
	// Another device of the same number is a different companion and must not
	// block the migration.
	otherDevice := types.NewADJID("5511999999999", 0, 12)
	jid := types.NewADJID("5511999999999", 0, 13)
	e := newMigrateTestEnv(t,
		models.Instance{ID: "existing", RemoteJID: otherDevice.String()},
		models.Instance{ID: "migrated"},
	)
	e.saveVictimDevice(t, otherDevice)

	device := e.s.container.NewDevice()
	device.ID = &jid
	device.LID = types.NewJID("222", types.HiddenUserServer)
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details:             randomBytes(t, 16),
		AccountSignatureKey: randomBytes(t, 32),
		AccountSignature:    randomBytes(t, 64),
		DeviceSignature:     randomBytes(t, 64),
	}

	imported, err := e.s.claimMigratedDevice(context.Background(), "migrated", device, attackerPreKeys(t))
	if err != nil {
		t.Fatalf("claimMigratedDevice: %v", err)
	}
	if imported != 3 {
		t.Fatalf("imported pre-keys = %d, want 3", imported)
	}
	if stored, err := e.s.container.GetDevice(context.Background(), jid); err != nil || stored == nil {
		t.Fatalf("migrated device not stored: %v, %v", stored, err)
	}
	if got := e.repo.byID["migrated"].RemoteJID; got != jid.String() {
		t.Fatalf("remoteJID = %q, want %q", got, jid.String())
	}
	if n := e.preKeyCount(t, otherDevice.String()); n != 1 {
		t.Fatalf("other device pre-keys = %d, want 1", n)
	}
}
