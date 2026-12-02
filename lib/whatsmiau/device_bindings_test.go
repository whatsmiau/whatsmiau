package whatsmiau

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func bindingTestCore(t *testing.T, driver, dsn, scope string) *Whatsmiau {
	t.Helper()
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err = db.Exec(bindingSchema); err != nil {
		t.Fatal(err)
	}
	redisClient := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { redisClient.Close() })
	repo := instances.NewRedis(redisClient)
	protocol, err := sqlstore.New(context.Background(), "sqlite3", "file:"+filepath.Join(t.TempDir(), "device.db")+"?_foreign_keys=on", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { protocol.Close() })
	return &Whatsmiau{container: protocol, repo: repo, bindings: &deviceBindings{db: db, scope: scope, instances: repo, shared: true}, clients: xsync.NewMap[string, *whatsmeow.Client](), lockConnection: xsync.NewMap[string, *sync.Mutex]()}
}

func TestDeviceBindingAcrossCores(t *testing.T) {
	run := func(t *testing.T, driver, dsn string) {
		a, b := bindingTestCore(t, driver, dsn, "a"), bindingTestCore(t, driver, dsn, "b")
		ctx := context.Background()
		user := uuid.NewString()
		device := types.JID{User: user, Device: 1, Server: types.DefaultUserServer}
		cs := []*Whatsmiau{a, b}
		clients := make([]*whatsmeow.Client, 2)
		accepted := make([]bool, 2)
		begin := make(chan struct{})
		var wg sync.WaitGroup
		for n, s := range cs {
			i := &models.Instance{ID: "sales"}
			if err := s.repo.Create(ctx, i); err != nil {
				t.Fatal(err)
			}
			c := newWhatsmeowClient(s.container.NewDevice(), nil)
			clients[n] = c
			s.clients.Store(i.ID, c)
			s.installPairGuard(i.ID, i.Generation, c)
			wg.Add(1)
			go func() { defer wg.Done(); <-begin; accepted[n] = c.PrePairCallback(device, "", "") }()
		}
		close(begin)
		wg.Wait()
		if accepted[0] == accepted[1] {
			t.Fatalf("expected exactly one accepted pairing: %v", accepted)
		}
		loser := 0
		if accepted[0] {
			loser = 1
		}
		winner := 1 - loser
		win := clients[winner]
		first := device
		win.Store.ID = &first
		win.Store.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
		if err := win.Store.Save(ctx); err != nil {
			t.Fatal(err)
		}
		if err := cs[winner].finishPair("sales", win); err != nil {
			t.Fatal(err)
		}
		saved, err := cs[winner].container.GetDevice(ctx, first)
		if err != nil || saved == nil {
			t.Fatal("protocol device was not persisted", err)
		}
		rows, err := cs[winner].bindings.savedBindings(ctx)
		if err != nil {
			t.Fatal(err)
		}
		record, err := cs[winner].bindings.instances.Exact(ctx, "sales")
		if err != nil {
			t.Fatal(err)
		}
		proof, err := cs[winner].bindings.restoreSaved(ctx, record, saved, rows)
		if err != nil {
			t.Fatal("could not restore confirmed device", err)
		}
		if _, err = cs[winner].deliveryInstance(proof); err != nil {
			t.Fatal(err)
		}
		device.Device = 2
		if !clients[loser].PrePairCallback(device, "", "") {
			t.Fatal("independent device on same number rejected")
		}
		old := clients[loser]
		old.Store.ID = &device
		cs[loser].clients.Delete("sales") // a late protocol save after replacement
		if err := old.Store.Save(ctx); !errors.Is(err, ErrDeviceConflict) {
			t.Fatalf("retired pairing saved: %v", err)
		}
		got, err := cs[loser].container.GetDevice(ctx, device)
		if err != nil || got != nil {
			t.Fatal("retired pairing changed protocol storage", err)
		}
	}
	t.Run("sqlite", func(t *testing.T) {
		run(t, "sqlite3", "file:"+filepath.Join(t.TempDir(), "claims.db")+"?_busy_timeout=3000")
	})
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("BINDING_TEST_POSTGRES")
		if dsn == "" {
			t.Skip("isolated PostgreSQL not configured")
		}
		run(t, "postgres", dsn)
	})
}

func TestDeliveryFencedAcrossRecreationAndRetry(t *testing.T) {
	ctx := context.Background()
	s := bindingTestCore(t, "sqlite3", "file:"+filepath.Join(t.TempDir(), "registry.db"), "a")
	i := &models.Instance{ID: "sales", RemoteJID: "123:1@s.whatsapp.net", Webhook: models.InstanceWebhook{Events: []string{"messages.upsert"}, Url: "https://customer.example/events"}}
	if err := s.repo.Create(ctx, i); err != nil {
		t.Fatal(err)
	}
	d := s.container.NewDevice()
	p, err := s.bindings.reserve(ctx, i, i.RemoteJID, d, "import")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.deliveryInstance(p); !errors.Is(err, ErrDeviceConflict) {
		t.Fatalf("pending migration emitted: %v", err)
	}
	if err = s.bindings.activate(ctx, p, "import"); err != nil {
		t.Fatal(err)
	}
	attempts := 0
	s.webhookClient = &http.Client{Transport: recoveryRoundTripper(func(r *http.Request) (*http.Response, error) {
		attempts++
		if err := s.repo.Delete(ctx, i.ID); err != nil {
			t.Fatal(err)
		}
		if err := s.repo.Create(ctx, &models.Instance{ID: i.ID, Webhook: i.Webhook}); err != nil {
			t.Fatal(err)
		}
		return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("")), Header: make(http.Header)}, nil
	})}
	s.processEmit(emitter{binding: &p, url: i.Webhook.Url, data: &WookEvent[WookMessageData]{Instance: i.ID, Event: WookMessagesUpsert}})
	if attempts != 1 {
		t.Fatalf("stale retry reached endpoint (%d requests)", attempts)
	}
}

func TestLegacyDeviceNeedsFleetEvidence(t *testing.T) {
	ctx := context.Background()
	s := bindingTestCore(t, "sqlite3", "file:"+filepath.Join(t.TempDir(), "registry.db"), "a")
	i := &models.Instance{ID: "old", Generation: uuid.NewString(), RemoteJID: "123:2@s.whatsapp.net"}
	d := s.container.NewDevice()
	if _, err := s.bindings.reserve(ctx, i, i.RemoteJID, d, "restore"); !errors.Is(err, ErrDeviceConflict) {
		t.Fatalf("adopted unverified legacy device: %v", err)
	}
}

func TestMigrationConflictBeforeProtocolWrite(t *testing.T) {
	ctx := context.Background()
	dsn := "file:" + filepath.Join(t.TempDir(), "claims.db")
	a, b := bindingTestCore(t, "sqlite3", dsn, "a"), bindingTestCore(t, "sqlite3", dsn, "b")
	device := a.container.NewDevice()
	jid := "100:3@s.whatsapp.net"
	original := &models.Instance{ID: "a", RemoteJID: jid}
	if err := a.repo.Create(ctx, original); err != nil {
		t.Fatal(err)
	}
	proof, err := a.bindings.reserve(ctx, original, jid, device, "import")
	if err != nil {
		t.Fatal(err)
	}
	if err = a.bindings.activate(ctx, proof, "import"); err != nil {
		t.Fatal(err)
	}
	attempted := &models.Instance{ID: "b"}
	if err = b.repo.Create(ctx, attempted); err != nil {
		t.Fatal(err)
	}
	buffer := func(k *[32]byte) baileysBuffer { return baileysBuffer{Data: base64.StdEncoding.EncodeToString(k[:])} }
	var creds baileysCreds
	creds.Me.ID = jid
	creds.Me.LID = "100:3@lid"
	creds.NoiseKey = baileysKeyPair{Private: buffer(device.NoiseKey.Priv), Public: buffer(device.NoiseKey.Pub)}
	creds.SignedIdentityKey = baileysKeyPair{Private: buffer(device.IdentityKey.Priv), Public: buffer(device.IdentityKey.Pub)}
	creds.SignedPreKey.KeyPair = baileysKeyPair{Private: buffer(device.SignedPreKey.Priv), Public: buffer(device.SignedPreKey.Pub)}
	raw, err := json.Marshal(creds)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.MigrateGeneration(ctx, attempted.ID, attempted.Generation, false, raw, nil); !errors.Is(err, ErrDeviceConflict) {
		t.Fatalf("unexpected migration result %v", err)
	}
	if devices, err := b.container.GetAllDevices(ctx); err != nil || len(devices) != 0 {
		t.Fatal("conflicting migration wrote a device", err)
	}
	if _, err = b.bindings.instances.Exact(ctx, attempted.ID); !errors.Is(err, instances.ErrorNotFound) {
		t.Fatal("conflict left an unusable instance", err)
	}
	if _, err = a.deliveryInstance(proof); err != nil {
		t.Fatal("migration displaced active reservation", err)
	}
}

func TestProtocolEventUsesOnlyItsOwnReceiver(t *testing.T) {
	ctx := context.Background()
	s := bindingTestCore(t, "sqlite3", "file:"+filepath.Join(t.TempDir(), "claims.db"), "test")
	s.handlerSemaphore = make(chan struct{}, 1)
	s.emitter = make(chan emitter, 4)
	clients := make(map[string]*whatsmeow.Client)
	destinations := make(map[string]string)
	for n, id := range []string{"sales", "support"} {
		jid := types.JID{User: "123", Device: uint16(n + 1), Server: types.DefaultUserServer}
		url := "https://" + id + ".example/events"
		i := &models.Instance{ID: id, RemoteJID: jid.String(), Webhook: models.InstanceWebhook{Url: url, Events: []string{"connection.update"}}}
		if err := s.repo.Create(ctx, i); err != nil {
			t.Fatal(err)
		}
		c := newWhatsmeowClient(s.container.NewDevice(), nil)
		c.Store.ID = &jid
		p, err := s.bindings.reserve(ctx, i, jid.String(), c.Store, "import")
		if err != nil {
			t.Fatal(err)
		}
		if err = s.bindings.activate(ctx, p, "import"); err != nil {
			t.Fatal(err)
		}
		s.clients.Store(id, c)
		s.clientBindings.Store(c, p)
		clients[id] = c
		destinations[id] = url
	}
	delivered := make(map[string]int)
	s.webhookClient = &http.Client{Transport: recoveryRoundTripper(func(r *http.Request) (*http.Response, error) {
		var event WookEvent[WookConnectionUpdateData]
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event.Data == nil || event.Data.Instance != event.Instance || r.URL.String() != destinations[event.Instance] {
			t.Fatal("crossed receiver or payload identity")
		}
		delivered[event.Instance]++
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	for id, c := range clients {
		s.handleClient(id, c)(&events.Disconnected{})
		select {
		case e := <-s.emitter:
			s.processEmit(e)
		case <-time.After(3 * time.Second):
			t.Fatal("verified event did not reach queue")
		}
	}
	s.handleClient("sales", clients["support"])(&events.Disconnected{})
	// Wait for the single handler slot to be released before inspecting the queue.
	s.handlerSemaphore <- struct{}{}
	<-s.handlerSemaphore
	if len(s.emitter) != 0 || delivered["sales"] != 1 || delivered["support"] != 1 {
		t.Fatal("unexpected cross-instance event or missing verified delivery")
	}
}
