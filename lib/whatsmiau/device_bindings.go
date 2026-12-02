package whatsmiau

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.uber.org/zap"
)

var ErrDeviceConflict = errors.New("device binding conflict")

const bindingSchema = `CREATE TABLE IF NOT EXISTS whatsmiau_device_binding (
 jid TEXT PRIMARY KEY, scope TEXT NOT NULL, instance_id TEXT NOT NULL,
 generation TEXT NOT NULL, identity_key TEXT NOT NULL, epoch TEXT NOT NULL UNIQUE, state TEXT NOT NULL,
 UNIQUE(scope,instance_id,generation)
)`

type deviceBindings struct {
	db        *sql.DB
	instances *instances.RedisInstance
	scope     string
	shared    bool
}

func openBindings(ctx context.Context, repo *instances.RedisInstance) (*deviceBindings, error) {
	dialect, dsn := env.Env.DBDialect, env.Env.DBURL
	shared := env.Env.BindingDBURL != ""
	if !shared && env.Env.BindingScope != "" {
		return nil, errors.New("shared binding database required for configured scope")
	}
	if shared {
		dialect, dsn = "postgres", env.Env.BindingDBURL
		if env.Env.BindingScope == "" {
			return nil, errors.New("binding scope required for shared database")
		}
	}
	db, err := sql.Open(dialect, dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(6)
	if dialect == "sqlite3" {
		db.SetMaxOpenConns(1)
	}
	if shared {
		// Provisioning creates the table and pre-seeds legacy bindings across all stores.
		_, err = db.ExecContext(ctx, "SELECT epoch FROM whatsmiau_device_binding LIMIT 0")
	} else {
		_, err = db.ExecContext(ctx, bindingSchema)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return &deviceBindings{db, repo, env.Env.BindingScope, shared}, nil
}

type savedBinding struct{ id, generation, key, epoch, state string }

func (b *deviceBindings) savedBindings(ctx context.Context) (map[string]savedBinding, error) {
	if !b.shared {
		return nil, nil
	}
	rows, err := b.db.QueryContext(ctx, `SELECT jid,instance_id,generation,identity_key,epoch,state FROM whatsmiau_device_binding WHERE scope=$1`, b.scope)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]savedBinding)
	for rows.Next() {
		var jid string
		var v savedBinding
		if err := rows.Scan(&jid, &v.id, &v.generation, &v.key, &v.epoch, &v.state); err != nil {
			return nil, err
		}
		out[jid] = v
	}
	return out, rows.Err()
}

func (b *deviceBindings) restoreSaved(ctx context.Context, i *models.Instance, d *store.Device, rows map[string]savedBinding) (models.WebhookBinding, error) {
	if !b.shared {
		return b.reserve(ctx, i, i.RemoteJID, d, "restore")
	}
	v, ok := rows[i.RemoteJID]
	if !ok || v.id != i.ID || v.generation != i.Generation || i.Generation == "" || d.IdentityKey == nil || d.IdentityKey.Priv == nil {
		bindingAlert("restore_mismatch", i.Generation)
		return models.WebhookBinding{}, ErrDeviceConflict
	}
	key := sha256.Sum256(d.IdentityKey.Priv[:])
	if hex.EncodeToString(key[:]) != v.key || (v.state != "pair" && v.state != "active") {
		bindingAlert("restore_mismatch", i.Generation)
		return models.WebhookBinding{}, ErrDeviceConflict
	}
	p := models.WebhookBinding{InstanceID: i.ID, Generation: i.Generation, Device: i.RemoteJID, Epoch: v.epoch}
	if v.state == "pair" {
		return p, b.activate(ctx, p, "pair")
	}
	return p, nil
}

func bindingAlert(reason, ref string) {
	zap.L().Error("whatsmiau_binding_conflict", zap.String("reason", reason), zap.String("reference", ref))
}

// Reserve is serialized by the device primary key even across different cores.
// A shared registry accepts legacy restoration only for a pre-audited row.
func (b *deviceBindings) reserve(ctx context.Context, i *models.Instance, jid string, d *store.Device, mode string) (models.WebhookBinding, error) {
	proof := models.WebhookBinding{InstanceID: i.ID, Generation: i.Generation, Device: jid}
	if jid == "" || i.Generation == "" || d == nil || d.IdentityKey == nil || d.IdentityKey.Priv == nil {
		return proof, ErrDeviceConflict
	}
	fingerprint := sha256.Sum256(d.IdentityKey.Priv[:])
	key := hex.EncodeToString(fingerprint[:])
	initial := mode
	if mode == "restore" {
		initial = "active"
	}
	if mode != "restore" || !b.shared {
		_, err := b.db.ExecContext(ctx, `INSERT INTO whatsmiau_device_binding(jid,scope,instance_id,generation,identity_key,epoch,state)
 VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, jid, b.scope, i.ID, i.Generation, key, uuid.NewString(), initial)
		if err != nil {
			return proof, err
		}
	}
	var state string
	err := b.db.QueryRowContext(ctx, `SELECT epoch,state FROM whatsmiau_device_binding WHERE jid=$1 AND scope=$2 AND instance_id=$3 AND generation=$4 AND identity_key=$5`, jid, b.scope, i.ID, i.Generation, key).Scan(&proof.Epoch, &state)
	if errors.Is(err, sql.ErrNoRows) {
		bindingAlert("reservation_rejected", i.Generation)
		return proof, ErrDeviceConflict
	}
	if err != nil {
		return proof, err
	}
	if mode == "restore" && state == "pair" {
		return proof, b.activate(ctx, proof, "pair")
	}
	if state != initial {
		bindingAlert("reservation_rejected", i.Generation)
		return proof, ErrDeviceConflict
	}
	return proof, nil
}

func (b *deviceBindings) activate(ctx context.Context, p models.WebhookBinding, mode string) error {
	r, err := b.db.ExecContext(ctx, `UPDATE whatsmiau_device_binding SET state='active' WHERE generation=$1 AND jid=$2 AND epoch=$3 AND state IN ($4,'active') AND scope=$5 AND instance_id=$6`, p.Generation, p.Device, p.Epoch, mode, b.scope, p.InstanceID)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrDeviceConflict
	}
	return nil
}

func (b *deviceBindings) verify(ctx context.Context, p models.WebhookBinding) (*models.Instance, error) {
	i, err := b.instances.Exact(ctx, p.InstanceID)
	if err != nil {
		return nil, err
	}
	if i.Generation == "" || i.Generation != p.Generation {
		return nil, ErrDeviceConflict
	}
	if p.Device == "" {
		if i.RemoteJID != "" {
			return nil, ErrDeviceConflict
		}
		return i, nil
	}
	if p.Epoch == "" || i.RemoteJID != p.Device {
		return nil, ErrDeviceConflict
	}
	var valid bool
	err = b.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM whatsmiau_device_binding WHERE jid=$1 AND scope=$2 AND instance_id=$3 AND generation=$4 AND epoch=$5 AND state='active')`, p.Device, b.scope, i.ID, i.Generation, p.Epoch).Scan(&valid)
	if err != nil {
		return nil, err
	}
	if !valid {
		return nil, ErrDeviceConflict
	}
	return i, nil
}

func (b *deviceBindings) release(ctx context.Context, p models.WebhookBinding) error {
	_, err := b.db.ExecContext(ctx, `DELETE FROM whatsmiau_device_binding WHERE jid=$1 AND scope=$2 AND generation=$3 AND epoch=$4`, p.Device, b.scope, p.Generation, p.Epoch)
	return err
}

// owned returns the durable receipt for this exact local incarnation, including
// reservations interrupted between the registry write and the Redis write.
func (b *deviceBindings) owned(ctx context.Context, i *models.Instance) (models.WebhookBinding, string, error) {
	p := models.WebhookBinding{InstanceID: i.ID, Generation: i.Generation}
	var state string
	err := b.db.QueryRowContext(ctx, `SELECT jid,epoch,state FROM whatsmiau_device_binding WHERE scope=$1 AND instance_id=$2 AND generation=$3`, b.scope, i.ID, i.Generation).Scan(&p.Device, &p.Epoch, &state)
	return p, state, err
}

// Called under the instance lock when no live client can still save this pair.
func (s *Whatsmiau) recoverPendingPair(ctx context.Context, i *models.Instance) error {
	p, state, err := s.bindings.owned(ctx, i)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if state != "pair" && (state != "active" || i.RemoteJID != p.Device) {
		return ErrDeviceConflict
	}
	jid, err := types.ParseJID(p.Device)
	if err != nil {
		return err
	}
	saved, err := s.container.GetDevice(ctx, jid)
	if err != nil {
		return err
	}
	if saved != nil {
		return ErrDeviceConflict
	}
	return s.unlinkBinding(ctx, p)
}

// Cold-path check for legacy records that do not yet have a registry entry.
func (b *deviceBindings) uniqueLocal(ctx context.Context, id, jid string) error {
	rows, err := b.instances.List(ctx, "")
	if err != nil {
		return err
	}
	for _, i := range rows {
		if i.RemoteJID == jid && i.ID != id {
			bindingAlert("ambiguous_device", "")
			return ErrDeviceConflict
		}
	}
	return nil
}

func (s *Whatsmiau) admitDevice(ctx context.Context, id, generation, jid string, d *store.Device, mode string) (models.WebhookBinding, error) {
	i, err := s.bindings.instances.Versioned(ctx, id)
	if err != nil {
		return models.WebhookBinding{}, err
	}
	if i.Generation != generation || (mode == "import" && i.RemoteJID != "" && i.RemoteJID != jid) {
		return models.WebhookBinding{}, ErrDeviceConflict
	}
	if err = s.bindings.uniqueLocal(ctx, id, jid); err != nil {
		return models.WebhookBinding{}, err
	}
	parsed, err := types.ParseJID(jid)
	if err != nil {
		return models.WebhookBinding{}, ErrDeviceConflict
	}
	saved, err := s.container.GetDevice(ctx, parsed)
	if err != nil {
		return models.WebhookBinding{}, err
	}
	if saved != nil && (mode == "pair" || saved.IdentityKey == nil || saved.IdentityKey.Priv == nil || d.IdentityKey == nil || d.IdentityKey.Priv == nil || *saved.IdentityKey.Priv != *d.IdentityKey.Priv) {
		return models.WebhookBinding{}, ErrDeviceConflict
	}
	if saved != nil && mode == "import" {
		var own bool
		err = s.bindings.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM whatsmiau_device_binding WHERE jid=$1 AND generation=$2 AND state='import')`, jid, i.Generation).Scan(&own)
		if err != nil {
			return models.WebhookBinding{}, err
		}
		if !own {
			return models.WebhookBinding{}, ErrDeviceConflict
		}
	}
	return s.bindings.reserve(ctx, i, jid, d, mode)
}

func (s *Whatsmiau) deliveryInstance(p models.WebhookBinding) (*models.Instance, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	i, err := s.bindings.verify(ctx, p)
	if err != nil {
		return nil, fmt.Errorf("verify webhook binding: %w", err)
	}
	i.Webhook.Binding = &p
	return i, nil
}

func (s *Whatsmiau) installPairGuard(id, generation string, c *whatsmeow.Client) {
	c.PrePairCallback = func(jid types.JID, _, _ string) bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
		lock.Lock()
		defer lock.Unlock()
		current, ok := s.clients.Load(id)
		if !ok || current != c {
			return false
		}
		proof, err := s.admitDevice(ctx, id, generation, jid.String(), c.Store, "pair")
		if err != nil {
			bindingAlert("pair_rejected", generation)
			return false
		}
		// Persist the proposed JID before the protocol saves the credentials. After a
		// crash recovery still requires the matching identity fingerprint in both stores.
		i, err := s.bindings.instances.Exact(ctx, id)
		if err == nil {
			err = s.bindings.instances.SetDevice(ctx, id, generation, i.RemoteJID, jid.String())
		}
		if err != nil {
			_ = s.bindings.release(ctx, proof)
			return false
		}
		c.Store.Container = &pairDeviceStore{DeviceContainer: c.Store.Container, service: s, client: c, proof: proof}
		s.clientBindings.Store(c, proof)
		return true
	}
}

func (s *Whatsmiau) finishPair(id string, c *whatsmeow.Client) error {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()
	current, ok := s.clients.Load(id)
	if !ok || current != c {
		return ErrDeviceConflict
	}
	if s.bindings != nil {
		v, ok := s.clientBindings.Load(c)
		if !ok {
			return ErrDeviceConflict
		}
		proof := v.(models.WebhookBinding)
		if c.Store.ID == nil || c.Store.ID.String() != proof.Device {
			return ErrDeviceConflict
		}
		if err := s.bindings.activate(context.Background(), proof, "pair"); err != nil {
			return err
		}
		if _, err := s.deliveryInstance(proof); err != nil {
			return err
		}
	} else if _, err := s.repo.Update(context.Background(), id, &models.Instance{RemoteJID: c.Store.ID.String()}); err != nil {
		return err
	}
	c.RemoveEventHandlers()
	c.AddEventHandler(s.handleClient(id, c))
	return nil
}

func (s *Whatsmiau) unlinkBinding(ctx context.Context, p models.WebhookBinding) error {
	if p.Device == "" {
		return nil
	}
	// Only clear metadata while this exact epoch still excludes another claim.
	current, _, err := s.bindings.owned(ctx, &models.Instance{ID: p.InstanceID, Generation: p.Generation})
	if err != nil {
		return err
	}
	if current != p {
		return ErrDeviceConflict
	}
	if err := s.bindings.instances.SetDevice(ctx, p.InstanceID, p.Generation, p.Device, ""); err != nil {
		return err
	}
	return s.bindings.release(ctx, p)
}

// logoutSaved handles an explicit logout after a process restart interrupted
// pairing or import. Never modify protocol data without matching the stored key.
func (s *Whatsmiau) logoutSaved(ctx context.Context, id string) error {
	i, err := s.bindings.instances.Exact(ctx, id)
	if errors.Is(err, instances.ErrorNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	p, _, err := s.bindings.owned(ctx, i)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if i.RemoteJID != "" && i.RemoteJID != p.Device {
		return ErrDeviceConflict
	}
	jid, err := types.ParseJID(p.Device)
	if err != nil {
		return err
	}
	saved, err := s.container.GetDevice(ctx, jid)
	if err != nil {
		return err
	}
	if saved != nil {
		if saved.IdentityKey == nil || saved.IdentityKey.Priv == nil || i.RemoteJID != p.Device {
			return ErrDeviceConflict
		}
		key := sha256.Sum256(saved.IdentityKey.Priv[:])
		var matches bool
		err = s.bindings.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM whatsmiau_device_binding WHERE jid=$1 AND scope=$2 AND generation=$3 AND epoch=$4 AND identity_key=$5)`, p.Device, s.bindings.scope, p.Generation, p.Epoch, hex.EncodeToString(key[:])).Scan(&matches)
		if err != nil {
			return err
		}
		if !matches {
			return ErrDeviceConflict
		}
		if err = saved.Delete(ctx); err != nil {
			return err
		}
	}
	return s.unlinkBinding(ctx, p)
}

func (s *Whatsmiau) cancelPendingPair(id string, c *whatsmeow.Client) {
	v, ok := s.clientBindings.Load(c)
	if !ok || s.bindings == nil {
		return
	}
	p := v.(models.WebhookBinding)
	if p.Device == "" {
		return
	}
	jid, err := types.ParseJID(p.Device)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	saved, err := s.container.GetDevice(ctx, jid)
	if err == nil && saved == nil {
		_ = s.unlinkBinding(ctx, p)
	}
}

// The protocol saves its device after PrePairCallback returns. Fence that
// write against cancellation/recreation using the same per-instance lock.
type pairDeviceStore struct {
	store.DeviceContainer
	service *Whatsmiau
	client  *whatsmeow.Client
	proof   models.WebhookBinding
}

func (p *pairDeviceStore) PutDevice(ctx context.Context, d *store.Device) error {
	s := p.service
	lock, _ := s.lockConnection.LoadOrStore(p.proof.InstanceID, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()
	c, ok := s.clients.Load(p.proof.InstanceID)
	if !ok || c != p.client {
		return ErrDeviceConflict
	}
	i, err := s.bindings.instances.Exact(ctx, p.proof.InstanceID)
	if err != nil {
		return err
	}
	receipt, state, err := s.bindings.owned(ctx, i)
	if err != nil {
		return err
	}
	if receipt != p.proof || state != "pair" || d != p.client.Store || d.ID == nil || d.ID.String() != p.proof.Device || i.Generation != p.proof.Generation || i.RemoteJID != p.proof.Device {
		return ErrDeviceConflict
	}
	return p.DeviceContainer.PutDevice(ctx, d)
}
