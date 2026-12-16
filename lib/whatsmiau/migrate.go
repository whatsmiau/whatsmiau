package whatsmiau

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	_ "github.com/lib/pq"
	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
	"go.uber.org/zap"

	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/server/dto"
)

type baileysBuffer struct {
	Type string `json:"type"`
	Data string `json:"data"`
}

type baileysKeyPair struct {
	Private baileysBuffer `json:"private"`
	Public  baileysBuffer `json:"public"`
}

type baileysSignedPreKey struct {
	KeyPair   baileysKeyPair `json:"keyPair"`
	Signature baileysBuffer  `json:"signature"`
	KeyID     uint32         `json:"keyId"`
}

type baileysAccount struct {
	Details             string `json:"details"`
	AccountSignatureKey string `json:"accountSignatureKey"`
	AccountSignature    string `json:"accountSignature"`
	DeviceSignature     string `json:"deviceSignature"`
}

type baileysCreds struct {
	NoiseKey          baileysKeyPair      `json:"noiseKey"`
	SignedIdentityKey baileysKeyPair      `json:"signedIdentityKey"`
	SignedPreKey      baileysSignedPreKey `json:"signedPreKey"`
	RegistrationID    uint32              `json:"registrationId"`
	AdvSecretKey      string              `json:"advSecretKey"`
	Account           baileysAccount      `json:"account"`
	Me                struct {
		ID   string `json:"id"`
		Name string `json:"name"`
		LID  string `json:"lid"`
	} `json:"me"`
	Platform string `json:"platform"`
}

func decodeBuffer(b baileysBuffer) ([]byte, error) {
	return base64.StdEncoding.DecodeString(b.Data)
}

func to32(b []byte) [32]byte {
	var arr [32]byte
	copy(arr[:], b)
	return arr
}

func to64(b []byte) [64]byte {
	var arr [64]byte
	copy(arr[:], b)
	return arr
}

type MigrateResult struct {
	JID       string
	LID       string
	PreKeys   int
	Connected bool
}

// Migrate imports a Baileys session and creates the instance that owns it. The
// instance record is created only after the session's JID is claimed, so a
// refused or failed migration leaves no instance behind.
func (s *Whatsmiau) Migrate(ctx context.Context, instance *models.Instance, credsRaw json.RawMessage, preKeys []dto.MigrationPreKey) (*MigrateResult, error) {
	instanceID := instance.ID
	var creds baileysCreds
	if err := json.Unmarshal(credsRaw, &creds); err != nil {
		return nil, fmt.Errorf("failed to parse creds: %w", err)
	}

	// Decode keys
	noisePriv, err := decodeBuffer(creds.NoiseKey.Private)
	if err != nil {
		return nil, fmt.Errorf("failed to decode noise key: %w", err)
	}
	identPriv, err := decodeBuffer(creds.SignedIdentityKey.Private)
	if err != nil {
		return nil, fmt.Errorf("failed to decode identity key: %w", err)
	}
	spkPriv, err := decodeBuffer(creds.SignedPreKey.KeyPair.Private)
	if err != nil {
		return nil, fmt.Errorf("failed to decode signed pre-key: %w", err)
	}
	spkSig, err := decodeBuffer(creds.SignedPreKey.Signature)
	if err != nil {
		return nil, fmt.Errorf("failed to decode signed pre-key signature: %w", err)
	}
	advSecret, err := base64.StdEncoding.DecodeString(creds.AdvSecretKey)
	if err != nil {
		return nil, fmt.Errorf("failed to decode adv secret: %w", err)
	}

	// Decode ADV account
	advDetails, err := base64.StdEncoding.DecodeString(creds.Account.Details)
	if err != nil {
		return nil, fmt.Errorf("failed to decode adv details: %w", err)
	}
	advAccSigKey, err := base64.StdEncoding.DecodeString(creds.Account.AccountSignatureKey)
	if err != nil {
		return nil, fmt.Errorf("failed to decode adv account sig key: %w", err)
	}
	advAccSig, err := base64.StdEncoding.DecodeString(creds.Account.AccountSignature)
	if err != nil {
		return nil, fmt.Errorf("failed to decode adv account sig: %w", err)
	}
	advDevSig, err := base64.StdEncoding.DecodeString(creds.Account.DeviceSignature)
	if err != nil {
		return nil, fmt.Errorf("failed to decode adv device sig: %w", err)
	}

	// Parse JIDs
	jid, err := types.ParseJID(creds.Me.ID)
	if err != nil {
		return nil, fmt.Errorf("failed to parse JID %q: %w", creds.Me.ID, err)
	}
	lid, err := types.ParseJID(creds.Me.LID)
	if err != nil {
		return nil, fmt.Errorf("failed to parse LID %q: %w", creds.Me.LID, err)
	}

	// Build key pairs from private keys
	noiseKP := keys.NewKeyPairFromPrivateKey(to32(noisePriv))
	identKP := keys.NewKeyPairFromPrivateKey(to32(identPriv))
	spkKP := keys.NewKeyPairFromPrivateKey(to32(spkPriv))

	// Verify public keys match
	noisePub, _ := decodeBuffer(creds.NoiseKey.Public)
	identPub, _ := decodeBuffer(creds.SignedIdentityKey.Public)
	spkPub, _ := decodeBuffer(creds.SignedPreKey.KeyPair.Public)

	if *noiseKP.Pub != to32(noisePub) || *identKP.Pub != to32(identPub) || *spkKP.Pub != to32(spkPub) {
		return nil, fmt.Errorf("public key derivation mismatch: keys are incompatible")
	}

	// Build ADV protobuf
	advAccount := &waAdv.ADVSignedDeviceIdentity{
		Details:             advDetails,
		AccountSignatureKey: advAccSigKey,
		AccountSignature:    advAccSig,
		DeviceSignature:     advDevSig,
	}

	// Build device
	sig64 := to64(spkSig)
	device := &store.Device{
		NoiseKey:    noiseKP,
		IdentityKey: identKP,
		SignedPreKey: &keys.PreKey{
			KeyPair:   *spkKP,
			KeyID:     creds.SignedPreKey.KeyID,
			Signature: &sig64,
		},
		RegistrationID: creds.RegistrationID,
		AdvSecretKey:   advSecret,
		ID:             &jid,
		LID:            lid,
		Account:        advAccount,
		Platform:       creds.Platform,
		PushName:       creds.Me.Name,
	}

	// Serialize persisted session replacement with connect, restart and logout.
	lock, _ := s.lockConnection.LoadOrStore(instanceID, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	preKeysImported, err := s.persistMigration(ctx, instance, device, preKeys)
	if err != nil {
		return nil, err
	}

	// Create client and connect
	client := newWhatsmeowClient(device, s.logger)
	client.AddEventHandler(s.handleClient(instanceID, client))
	s.storeClient(instanceID, client)

	connected := false
	if err := client.Connect(); err != nil {
		zap.L().Error("migration: failed to connect", zap.Error(err))
	} else {
		connected = client.IsConnected()
	}

	return &MigrateResult{
		JID:       jid.String(),
		LID:       lid.String(),
		PreKeys:   preKeysImported,
		Connected: connected,
	}, nil
}

// ErrMigrationSessionInUse is returned when the migrated session's JID is
// already held by a device or by another instance on this server.
var ErrMigrationSessionInUse = errors.New("this WhatsApp session is already linked to another instance")

// ErrMigrationCreateInstance wraps a failure to create the instance record
// after the session was claimed. The claim is released before returning.
var ErrMigrationCreateInstance = errors.New("failed to create instance")

// insertDeviceIfAbsentQuery mirrors the columns of whatsmeow's PutDevice, but
// never touches an existing row: whatsmeow upserts by JID, so the session's
// owner is decided here, atomically in the database, by whoever inserts first.
const insertDeviceIfAbsentQuery = `
	INSERT INTO whatsmeow_device (jid, lid, registration_id, noise_key, identity_key,
								  signed_pre_key, signed_pre_key_id, signed_pre_key_sig,
								  adv_key, adv_details, adv_account_sig, adv_account_sig_key, adv_device_sig,
								  platform, business_name, push_name, facebook_uuid, lid_migration_ts, companion_meta_nonce)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
	ON CONFLICT (jid) DO NOTHING
`

// persistMigration claims the session's JID, stores its device and pre-keys
// and creates the instance with that remoteJID. The JID comes from the
// caller's creds and nothing proves it belongs to them, so the migration is
// refused when the JID is another instance's remoteJID or already has a
// device. If the instance cannot be created, the device inserted here is
// removed so that the same migration can be retried.
func (s *Whatsmiau) persistMigration(ctx context.Context, instance *models.Instance, device *store.Device, preKeys []dto.MigrationPreKey) (int, error) {
	jid := *device.ID

	// An instance can keep its remoteJID after its device is gone (logout does
	// not clear it). Restart and startup resolve devices by remoteJID, so a
	// second instance with the same one must not be created either.
	instances, err := s.repo.List(ctx, "")
	if err != nil {
		return 0, fmt.Errorf("failed to list instances: %w", err)
	}
	for _, inst := range instances {
		if inst.RemoteJID == "" {
			continue
		}
		other, parseErr := types.ParseJID(inst.RemoteJID)
		if inst.RemoteJID == jid.String() || (parseErr == nil && other == jid) {
			zap.L().Warn("migration: refused, remoteJID held by another instance", zap.String("instance", instance.ID), zap.String("jid", jid.String()), zap.String("holder", inst.ID))
			return 0, ErrMigrationSessionInUse
		}
	}

	claimed, err := insertDeviceIfAbsent(ctx, device)
	if err != nil {
		return 0, fmt.Errorf("failed to save device: %w", err)
	}
	if !claimed {
		zap.L().Warn("migration: refused, device already exists", zap.String("instance", instance.ID), zap.String("jid", jid.String()))
		return 0, ErrMigrationSessionInUse
	}

	// The row is ours now; PutDevice only refreshes the same metadata on it and
	// wires the device's stores for the client.
	if err := s.container.PutDevice(ctx, device); err != nil {
		releaseMigratedDevice(ctx, device)
		return 0, fmt.Errorf("failed to save device: %w", err)
	}
	zap.L().Info("migration: device saved", zap.String("jid", jid.String()))

	preKeysImported := 0
	if len(preKeys) > 0 {
		preKeysImported, err = s.importPreKeys(ctx, jid.String(), preKeys)
		if err != nil {
			zap.L().Error("migration: failed to import some pre-keys", zap.Error(err))
		}
	}

	record := *instance
	record.RemoteJID = jid.String()
	if err := s.repo.Create(ctx, &record); err != nil {
		releaseMigratedDevice(ctx, device)
		return 0, fmt.Errorf("%w: %w", ErrMigrationCreateInstance, err)
	}

	return preKeysImported, nil
}

func insertDeviceIfAbsent(ctx context.Context, device *store.Device) (bool, error) {
	db, err := sql.Open(env.Env.DBDialect, env.Env.DBURL)
	if err != nil {
		return false, err
	}
	defer db.Close()

	// facebook_uuid stays NULL: migrated sessions never carry one.
	res, err := db.ExecContext(ctx, insertDeviceIfAbsentQuery,
		device.ID, device.LID, device.RegistrationID, device.NoiseKey.Priv[:], device.IdentityKey.Priv[:],
		device.SignedPreKey.Priv[:], device.SignedPreKey.KeyID, device.SignedPreKey.Signature[:],
		device.AdvSecretKey, device.Account.Details, device.Account.AccountSignature, device.Account.AccountSignatureKey, device.Account.DeviceSignature,
		device.Platform, device.BusinessName, device.PushName, nil, device.LIDMigrationTimestamp, device.CompanionMetaNonce,
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// releaseMigratedDevice deletes the device row this migration inserted, and its
// pre-keys. The noise key in the condition keeps it from removing a row that
// another attempt inserted after this one was released. It runs even if the
// request was canceled, since leaving the row would block every retry.
func releaseMigratedDevice(ctx context.Context, device *store.Device) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()

	logFailure := func(err error) {
		zap.L().Error("migration: failed to release claimed device", zap.String("jid", device.ID.String()), zap.Error(err))
	}
	db, err := sql.Open(env.Env.DBDialect, env.Env.DBURL)
	if err != nil {
		logFailure(err)
		return
	}
	defer db.Close()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		logFailure(err)
		return
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, "DELETE FROM whatsmeow_device WHERE jid=$1 AND noise_key=$2", device.ID, device.NoiseKey.Priv[:])
	if err != nil {
		logFailure(err)
		return
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		if err != nil {
			logFailure(err)
		}
		return
	}
	// Pre-keys cascade with foreign keys on; delete them explicitly for
	// connections where SQLite foreign keys are off.
	if _, err := tx.ExecContext(ctx, "DELETE FROM whatsmeow_pre_keys WHERE jid=$1", device.ID); err != nil {
		logFailure(err)
		return
	}
	if err := tx.Commit(); err != nil {
		logFailure(err)
	}
}

func (s *Whatsmiau) importPreKeys(ctx context.Context, jidStr string, preKeys []dto.MigrationPreKey) (int, error) {
	dbURI := env.Env.DBURL
	dialect := env.Env.DBDialect

	db, err := sql.Open(dialect, dbURI)
	if err != nil {
		return 0, fmt.Errorf("failed to open db for pre-keys: %w", err)
	}
	defer db.Close()

	query := "INSERT OR IGNORE INTO whatsmeow_pre_keys (jid, key_id, key, uploaded) VALUES ($1, $2, $3, $4)"
	if dialect == "postgres" {
		query = "INSERT INTO whatsmeow_pre_keys (jid, key_id, key, uploaded) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING"
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, query)
	if err != nil {
		return 0, fmt.Errorf("failed to prepare statement: %w", err)
	}
	defer stmt.Close()

	imported := 0
	for _, pk := range preKeys {
		privBytes, err := base64.StdEncoding.DecodeString(pk.Private.Data)
		if err != nil {
			continue
		}
		if _, err := stmt.ExecContext(ctx, jidStr, pk.KeyID, privBytes, true); err != nil {
			continue
		}
		imported++
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("failed to commit: %w", err)
	}
	return imported, nil
}
