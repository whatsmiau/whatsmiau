package whatsmiau

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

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

// migrateTestRepo is an instance repository shared by concurrent migrations.
// createErr, when set, fails Create; onList, when set, runs before List.
type migrateTestRepo struct {
	mu        sync.Mutex
	byID      map[string]models.Instance
	createErr error
	onList    func()
}

func (r *migrateTestRepo) Create(_ context.Context, instance *models.Instance) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.createErr != nil {
		return r.createErr
	}
	if _, ok := r.byID[instance.ID]; ok {
		return errors.New("instance already exists")
	}
	r.byID[instance.ID] = *instance
	return nil
}

func (r *migrateTestRepo) List(_ context.Context, id string) ([]models.Instance, error) {
	r.mu.Lock()
	onList := r.onList
	r.mu.Unlock()
	if onList != nil {
		onList()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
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
	r.mu.Lock()
	defer r.mu.Unlock()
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
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.byID, id)
	return nil
}

func (r *migrateTestRepo) get(id string) (models.Instance, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	inst, ok := r.byID[id]
	return inst, ok
}

type migrateTestEnv struct {
	s       *Whatsmiau
	repo    *migrateTestRepo
	db      *sql.DB
	dialect string
	dbURL   string
}

func newMigrateTestEnv(t *testing.T, instances ...models.Instance) *migrateTestEnv {
	t.Helper()
	// The busy timeout lets concurrent writers wait for SQLite's file lock, as
	// Postgres writers wait for a row lock.
	dbURL := "file:" + filepath.Join(t.TempDir(), "whatsmeow.db") + "?_foreign_keys=on&_busy_timeout=10000"
	return newMigrateTestEnvDB(t, "sqlite3", dbURL, instances...)
}

func newMigrateTestEnvDB(t *testing.T, dialect, dbURL string, instances ...models.Instance) *migrateTestEnv {
	t.Helper()
	oldDialect, oldURL := env.Env.DBDialect, env.Env.DBURL
	env.Env.DBDialect, env.Env.DBURL = dialect, dbURL
	t.Cleanup(func() { env.Env.DBDialect, env.Env.DBURL = oldDialect, oldURL })

	db, err := sql.Open(dialect, dbURL)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	repo := &migrateTestRepo{byID: map[string]models.Instance{}}
	for _, inst := range instances {
		repo.byID[inst.ID] = inst
	}
	e := &migrateTestEnv{repo: repo, db: db, dialect: dialect, dbURL: dbURL}
	e.s = e.newCore(t)
	return e
}

// newCore returns a core with its own whatsmeow container on the shared
// database and the shared instance repository, like a second process.
func (e *migrateTestEnv) newCore(t *testing.T) *Whatsmiau {
	t.Helper()
	container, err := sqlstore.New(context.Background(), e.dialect, e.dbURL, nil)
	if err != nil {
		t.Fatalf("sqlstore.New: %v", err)
	}
	t.Cleanup(func() { _ = container.Close() })
	return &Whatsmiau{
		container:      container,
		repo:           e.repo,
		clients:        xsync.NewMap[string, *whatsmeow.Client](),
		lockConnection: xsync.NewMap[string, *sync.Mutex](),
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

func randomAccount(t *testing.T) *waAdv.ADVSignedDeviceIdentity {
	return &waAdv.ADVSignedDeviceIdentity{
		Details:             randomBytes(t, 16),
		AccountSignatureKey: randomBytes(t, 32),
		AccountSignature:    randomBytes(t, 64),
		DeviceSignature:     randomBytes(t, 64),
	}
}

// saveVictimDevice stores a paired device for jid, as the pairing flow would.
func (e *migrateTestEnv) saveVictimDevice(t *testing.T, jid types.JID) *store.Device {
	t.Helper()
	device := e.s.container.NewDevice()
	device.ID = &jid
	device.LID = types.NewJID("111111111111111", types.HiddenUserServer)
	device.PushName = "Victim"
	device.Platform = "android"
	device.Account = randomAccount(t)
	if err := e.s.container.PutDevice(context.Background(), device); err != nil {
		t.Fatalf("PutDevice(victim): %v", err)
	}
	if _, err := e.db.Exec("INSERT INTO whatsmeow_pre_keys (jid, key_id, key, uploaded) VALUES ($1, $2, $3, $4)", jid.String(), 1, randomBytes(t, 32), true); err != nil {
		t.Fatalf("insert victim pre-key: %v", err)
	}
	return device
}

// migratedDevice builds a device the way Migrate does from Baileys creds.
func migratedDevice(t *testing.T, jid types.JID) *store.Device {
	t.Helper()
	sig := [64]byte(randomBytes(t, 64))
	return &store.Device{
		NoiseKey:       keys.NewKeyPair(),
		IdentityKey:    keys.NewKeyPair(),
		SignedPreKey:   &keys.PreKey{KeyPair: *keys.NewKeyPair(), KeyID: 1, Signature: &sig},
		RegistrationID: 1234,
		AdvSecretKey:   randomBytes(t, 32),
		ID:             &jid,
		LID:            types.NewJID("222", types.HiddenUserServer),
		Account:        randomAccount(t),
		Platform:       "web",
		PushName:       "Migrated",
	}
}

func (e *migrateTestEnv) preKeyCount(t *testing.T, jid string) int {
	t.Helper()
	var n int
	if err := e.db.QueryRow("SELECT COUNT(*) FROM whatsmeow_pre_keys WHERE jid=$1", jid).Scan(&n); err != nil {
		t.Fatalf("count pre-keys: %v", err)
	}
	return n
}

func (e *migrateTestEnv) storedDevice(t *testing.T, jid types.JID) *store.Device {
	t.Helper()
	device, err := e.s.container.GetDevice(context.Background(), jid)
	if err != nil {
		t.Fatalf("GetDevice: %v", err)
	}
	return device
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
	e := newMigrateTestEnv(t, models.Instance{ID: "victim", RemoteJID: victimJID.String()})
	victim := e.saveVictimDevice(t, victimJID)

	_, err := e.s.Migrate(context.Background(), &models.Instance{ID: "attacker"}, attackerCreds(t, victimJID.String(), "999@lid"), attackerPreKeys(t))
	if !errors.Is(err, ErrMigrationSessionInUse) {
		t.Fatalf("Migrate error = %v, want ErrMigrationSessionInUse", err)
	}

	stored := e.storedDevice(t, victimJID)
	if stored == nil {
		t.Fatal("victim device removed")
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
	if _, ok := e.repo.get("attacker"); ok {
		t.Fatal("refused migration created an instance")
	}
	if _, ok := e.s.clients.Load("attacker"); ok {
		t.Fatal("a client was stored for the refused migration")
	}
}

func TestMigrateRefusesRemoteJIDHeldByAnotherInstance(t *testing.T) {
	// The holder logged out: its device row is gone but its remoteJID stays,
	// and Restart would load whatever device has that JID.
	jid := types.NewADJID("5511999999999", 0, 12)
	e := newMigrateTestEnv(t, models.Instance{ID: "holder", RemoteJID: jid.String()})

	_, err := e.s.Migrate(context.Background(), &models.Instance{ID: "attacker"}, attackerCreds(t, jid.String(), "999@lid"), attackerPreKeys(t))
	if !errors.Is(err, ErrMigrationSessionInUse) {
		t.Fatalf("Migrate error = %v, want ErrMigrationSessionInUse", err)
	}
	if stored := e.storedDevice(t, jid); stored != nil {
		t.Fatal("device row created for refused migration")
	}
	if n := e.preKeyCount(t, jid.String()); n != 0 {
		t.Fatalf("pre-keys = %d, want 0", n)
	}
	if _, ok := e.repo.get("attacker"); ok {
		t.Fatal("refused migration created an instance")
	}
}

func TestMigrateRefusesEquivalentJIDSpelling(t *testing.T) {
	// "user.0:12" parses to the same JID as "user:12".
	jid := types.NewADJID("5511999999999", 0, 12)
	e := newMigrateTestEnv(t, models.Instance{ID: "victim", RemoteJID: jid.String()})
	e.saveVictimDevice(t, jid)

	_, err := e.s.Migrate(context.Background(), &models.Instance{ID: "attacker"}, attackerCreds(t, "5511999999999.0:12@s.whatsapp.net", "999@lid"), nil)
	if !errors.Is(err, ErrMigrationSessionInUse) {
		t.Fatalf("Migrate error = %v, want ErrMigrationSessionInUse", err)
	}
}

func TestPersistMigrationStoresFreeJID(t *testing.T) {
	// Another device of the same number is a different companion and must not
	// block the migration.
	otherDevice := types.NewADJID("5511999999999", 0, 12)
	jid := types.NewADJID("5511999999999", 0, 13)
	e := newMigrateTestEnv(t, models.Instance{ID: "existing", RemoteJID: otherDevice.String()})
	e.saveVictimDevice(t, otherDevice)
	device := migratedDevice(t, jid)

	imported, err := e.s.persistMigration(context.Background(), &models.Instance{ID: "migrated"}, device, attackerPreKeys(t))
	if err != nil {
		t.Fatalf("persistMigration: %v", err)
	}
	if imported != 3 {
		t.Fatalf("imported pre-keys = %d, want 3", imported)
	}
	stored := e.storedDevice(t, jid)
	if stored == nil {
		t.Fatal("migrated device not stored")
	}
	// Every column written by the conditional insert reads back as PutDevice would store it.
	if *stored.NoiseKey.Priv != *device.NoiseKey.Priv || *stored.IdentityKey.Priv != *device.IdentityKey.Priv ||
		*stored.SignedPreKey.Priv != *device.SignedPreKey.Priv || *stored.SignedPreKey.Signature != *device.SignedPreKey.Signature ||
		stored.SignedPreKey.KeyID != device.SignedPreKey.KeyID || stored.RegistrationID != device.RegistrationID ||
		string(stored.AdvSecretKey) != string(device.AdvSecretKey) || stored.LID != device.LID ||
		stored.Platform != device.Platform || stored.PushName != device.PushName ||
		string(stored.Account.Details) != string(device.Account.Details) ||
		string(stored.Account.AccountSignature) != string(device.Account.AccountSignature) ||
		string(stored.Account.AccountSignatureKey) != string(device.Account.AccountSignatureKey) ||
		string(stored.Account.DeviceSignature) != string(device.Account.DeviceSignature) {
		t.Fatal("stored device differs from the migrated one")
	}
	inst, ok := e.repo.get("migrated")
	if !ok || inst.RemoteJID != jid.String() {
		t.Fatalf("instance = %+v (exists=%v), want remoteJID %q", inst, ok, jid.String())
	}
	if n := e.preKeyCount(t, otherDevice.String()); n != 1 {
		t.Fatalf("other device pre-keys = %d, want 1", n)
	}
}

func TestPersistMigrationHasOneWinnerAcrossCores(t *testing.T) {
	// Several cores sharing the database and the instance store migrate the
	// same JID at once: exactly one of them gets it.
	jid := types.NewADJID("5511999999999", 0, 12)
	e := newMigrateTestEnv(t)
	cores := []*Whatsmiau{e.s, e.newCore(t), e.newCore(t)}

	const attempts = 12
	devices := make([]*store.Device, attempts)
	errs := make([]error, attempts)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range attempts {
		devices[i] = migratedDevice(t, jid)
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, errs[i] = cores[i%len(cores)].persistMigration(context.Background(), &models.Instance{ID: fmt.Sprintf("inst-%d", i)}, devices[i], nil)
		}()
	}
	close(start)
	wg.Wait()

	winner := -1
	for i, err := range errs {
		switch {
		case err == nil:
			if winner != -1 {
				t.Fatalf("attempts %d and %d both claimed the JID", winner, i)
			}
			winner = i
		case !errors.Is(err, ErrMigrationSessionInUse):
			t.Fatalf("attempt %d: unexpected error %v", i, err)
		}
	}
	if winner == -1 {
		t.Fatal("no attempt claimed the JID")
	}
	stored := e.storedDevice(t, jid)
	if stored == nil || *stored.NoiseKey.Priv != *devices[winner].NoiseKey.Priv {
		t.Fatal("stored device is not the winner's")
	}
	for i := range attempts {
		_, ok := e.repo.get(fmt.Sprintf("inst-%d", i))
		if ok != (i == winner) {
			t.Fatalf("instance inst-%d exists=%v, winner=%d", i, ok, winner)
		}
	}
}

func TestPersistMigrationReleasesClaimWhenInstanceCreateFails(t *testing.T) {
	jid := types.NewADJID("5511999999999", 0, 12)
	e := newMigrateTestEnv(t)
	e.repo.createErr = errors.New("redis unavailable")
	device := migratedDevice(t, jid)

	_, err := e.s.persistMigration(context.Background(), &models.Instance{ID: "migrated"}, device, attackerPreKeys(t))
	if !errors.Is(err, ErrMigrationCreateInstance) {
		t.Fatalf("persistMigration error = %v, want ErrMigrationCreateInstance", err)
	}
	if stored := e.storedDevice(t, jid); stored != nil {
		t.Fatal("device left behind after failed instance creation")
	}
	if n := e.preKeyCount(t, jid.String()); n != 0 {
		t.Fatalf("pre-keys left behind = %d", n)
	}

	// Once the store recovers, the same migration goes through.
	e.repo.createErr = nil
	if _, err := e.s.persistMigration(context.Background(), &models.Instance{ID: "migrated"}, device, attackerPreKeys(t)); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if inst, ok := e.repo.get("migrated"); !ok || inst.RemoteJID != jid.String() {
		t.Fatalf("retry instance = %+v (exists=%v)", inst, ok)
	}
	if stored := e.storedDevice(t, jid); stored == nil || *stored.NoiseKey.Priv != *device.NoiseKey.Priv {
		t.Fatal("retry did not store the device")
	}
	if n := e.preKeyCount(t, jid.String()); n != 3 {
		t.Fatalf("retry pre-keys = %d, want 3", n)
	}
}

func TestReleaseMigratedDeviceKeepsAnotherAttemptsRow(t *testing.T) {
	jid := types.NewADJID("5511999999999", 0, 12)
	e := newMigrateTestEnv(t)
	owner := migratedDevice(t, jid)
	if _, err := e.s.persistMigration(context.Background(), &models.Instance{ID: "owner"}, owner, attackerPreKeys(t)); err != nil {
		t.Fatalf("persistMigration(owner): %v", err)
	}

	releaseMigratedDevice(context.Background(), migratedDevice(t, jid))

	if stored := e.storedDevice(t, jid); stored == nil || *stored.NoiseKey.Priv != *owner.NoiseKey.Priv {
		t.Fatal("release removed a row it did not insert")
	}
	if n := e.preKeyCount(t, jid.String()); n != 3 {
		t.Fatalf("owner pre-keys = %d, want 3", n)
	}
}

func TestPersistMigrationDoesNotWaitOnOtherMigrations(t *testing.T) {
	e := newMigrateTestEnv(t)
	release := make(chan struct{})
	blocked := make(chan struct{})
	var once sync.Once
	// The first migration stalls in storage; the others must not wait for it.
	e.repo.onList = func() {
		first := false
		once.Do(func() { first = true })
		if first {
			close(blocked)
			<-release
		}
	}

	slowJID := types.NewADJID("5511999999999", 0, 12)
	slowDone := make(chan error, 1)
	go func() {
		_, err := e.s.persistMigration(context.Background(), &models.Instance{ID: "slow"}, migratedDevice(t, slowJID), nil)
		slowDone <- err
	}()
	<-blocked

	otherJID := types.NewADJID("5511888888888", 0, 7)
	done := make(chan error, 1)
	go func() {
		_, err := e.s.persistMigration(context.Background(), &models.Instance{ID: "other"}, migratedDevice(t, otherJID), nil)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("independent migration: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("independent migration waited for the stalled one")
	}

	canceledJID := types.NewADJID("5511777777777", 0, 3)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	canceled := make(chan error, 1)
	go func() {
		_, err := e.s.persistMigration(ctx, &models.Instance{ID: "canceled"}, migratedDevice(t, canceledJID), nil)
		canceled <- err
	}()
	select {
	case err := <-canceled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled migration error = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("canceled migration waited for the stalled one")
	}
	if stored := e.storedDevice(t, canceledJID); stored != nil {
		t.Fatal("canceled migration stored a device")
	}
	if _, ok := e.repo.get("canceled"); ok {
		t.Fatal("canceled migration created an instance")
	}

	close(release)
	if err := <-slowDone; err != nil {
		t.Fatalf("stalled migration: %v", err)
	}
}
