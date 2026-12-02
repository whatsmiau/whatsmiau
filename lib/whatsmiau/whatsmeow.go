package whatsmiau

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/interfaces"
	filestorage "github.com/verbeux-ai/whatsmiau/lib/storage"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
	"github.com/verbeux-ai/whatsmiau/services"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waWa6"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	"go.uber.org/zap"
	"golang.org/x/net/context"
	"google.golang.org/protobuf/proto"
)

type Whatsmiau struct {
	bindings           *deviceBindings
	clientBindings     sync.Map // live client -> immutable reservation receipt
	clients            *xsync.Map[string, *whatsmeow.Client]
	callClients        *xsync.Map[string, *meowcaller.Client]
	callBridges        *xsync.Map[string, *callBridge]
	container          *sqlstore.Container
	logger             waLog.Logger
	repo               interfaces.InstanceRepository
	qrCache            *xsync.Map[string, string]
	pairingCache       *xsync.Map[string, string]
	pairingErrorCache  *xsync.Map[string, string]
	observerRunning    *xsync.Map[string, *whatsmeow.Client]
	instanceCache      *xsync.Map[string, models.Instance]
	lockConnection     *xsync.Map[string, *sync.Mutex]
	connectPhoneNumber *xsync.Map[string, string]
	emitter            chan emitter
	httpClient         *http.Client
	webhookClient      *http.Client
	linkPreviewClient  *http.Client
	fileStorage        interfaces.Storage
	handlerSemaphore   chan struct{}
	pendingSyncs       *xsync.Map[string, *pendingSyncWaiter]
	syncLocks          *xsync.Map[string, *sync.Mutex]
}

var instance *Whatsmiau
var mu = &sync.Mutex{}

const loadMiauConnectConcurrency = 10

var ErrAwaitingConnection = errors.New("saved session connection is pending")

func newWhatsmeowClient(device *store.Device, logger waLog.Logger) *whatsmeow.Client {
	client := whatsmeow.NewClient(device, logger)
	// A temporary dial failure must not strand an already-paired session.
	// Fresh QR/pairing attempts retain their existing timeout and cleanup flow.
	client.InitialAutoReconnect = device.ID != nil && !device.Deleted
	return client
}

func runLoadMiauTasks[T any](items []T, task func(T)) {
	semaphore := make(chan struct{}, loadMiauConnectConcurrency)
	var wg sync.WaitGroup

	for _, item := range items {
		semaphore <- struct{}{}
		wg.Add(1)
		go func(item T) {
			defer wg.Done()
			defer func() { <-semaphore }()
			task(item)
		}(item)
	}

	wg.Wait()
}

func Get() *Whatsmiau {
	mu.Lock()
	defer mu.Unlock()
	return instance
}

func (s *Whatsmiau) storeClient(id string, client *whatsmeow.Client) {
	s.registerCallClient(id, client)
	s.clients.Store(id, client)
}

func (s *Whatsmiau) deleteClient(id string) {
	if c, ok := s.clients.Load(id); ok {
		s.clientBindings.Delete(c)
	}
	s.removeCallClient(id)
	s.clients.Delete(id)
}

func LoadMiau(ctx context.Context, container *sqlstore.Container) {
	mu.Lock()
	defer mu.Unlock()
	deviceStore, err := container.GetAllDevices(ctx)
	if err != nil {
		panic(err)
	}

	level := "INFO"
	if env.Env.DebugWhatsmeow {
		level = "DEBUG"
	}

	repo := instances.NewRedis(services.Redis())
	bindings, err := openBindings(ctx, repo)
	if err != nil {
		panic("device binding registry unavailable")
	}
	instanceList, err := repo.List(ctx, "")
	if err != nil {
		zap.L().Fatal("failed to list instances", zap.Error(err))
	}

	ambiguous := make(map[string]bool)
	instanceByRemoteJid := make(map[string]models.Instance)
	for _, inst := range instanceList {
		if len(inst.RemoteJID) <= 0 {
			continue
		}

		if previous, exists := instanceByRemoteJid[inst.RemoteJID]; exists && previous.ID != inst.ID {
			ambiguous[inst.RemoteJID] = true
			bindingAlert("ambiguous_device", inst.Generation)
		}
		instanceByRemoteJid[inst.RemoteJID] = inst
	}

	clients := xsync.NewMap[string, *whatsmeow.Client]()
	callClients := xsync.NewMap[string, *meowcaller.Client]()
	callBridges := xsync.NewMap[string, *callBridge]()

	clientLog := waLog.Stdout("Client", level, false)
	clientsToConnect := make([]*whatsmeow.Client, 0, len(deviceStore))
	proofs := make(map[*whatsmeow.Client]models.WebhookBinding)
	saved, err := bindings.savedBindings(ctx)
	if err != nil {
		panic("cannot read saved device bindings")
	}
	for _, device := range deviceStore {
		client := newWhatsmeowClient(device, clientLog)
		if client.Store.ID == nil {
			zap.L().Error("device without id on db")
			continue
		}

		instanceFound, ok := instanceByRemoteJid[client.Store.ID.String()]
		if ok && !ambiguous[client.Store.ID.String()] {
			current := &instanceFound
			if !bindings.shared && current.Generation == "" {
				current, err = repo.Versioned(ctx, instanceFound.ID)
				if err != nil {
					panic("cannot version saved instance")
				}
				if current.RemoteJID != device.ID.String() {
					bindingAlert("restore_mismatch", current.Generation)
					continue
				}
			}
			proof, e := bindings.restoreSaved(ctx, current, device, saved)
			if errors.Is(e, ErrDeviceConflict) {
				continue
			}
			if e != nil {
				panic("cannot verify saved device binding")
			}
			proofs[client] = proof
			configProxy(client, instanceFound.ID, instanceFound.InstanceProxy)
			if env.Env.CallsEnabled {
				callClients.Store(instanceFound.ID, newCallClient(client))
			}
			clients.Store(instanceFound.ID, client)
			clientsToConnect = append(clientsToConnect, client)
			continue
		}

		// Unassigned and ambiguous devices retain their saved credentials.
	}

	storage, err := filestorage.New(ctx, env.Env)
	if err != nil {
		zap.L().Panic("failed to create media storage", zap.Error(err))
	}

	instance = &Whatsmiau{
		bindings:           bindings,
		clients:            clients,
		callClients:        callClients,
		callBridges:        callBridges,
		container:          container,
		logger:             clientLog,
		repo:               repo,
		qrCache:            xsync.NewMap[string, string](),
		pairingCache:       xsync.NewMap[string, string](),
		pairingErrorCache:  xsync.NewMap[string, string](),
		instanceCache:      xsync.NewMap[string, models.Instance](),
		observerRunning:    xsync.NewMap[string, *whatsmeow.Client](),
		lockConnection:     xsync.NewMap[string, *sync.Mutex](),
		connectPhoneNumber: xsync.NewMap[string, string](),
		emitter:            make(chan emitter, env.Env.EmitterBufferSize),
		httpClient:         newMediaHTTPClient(),
		webhookClient: &http.Client{
			Timeout:       time.Second * 30,
			CheckRedirect: rejectWebhookRedirect,
		},
		linkPreviewClient: newLinkPreviewHTTPClient(),
		fileStorage:       storage,
		handlerSemaphore:  make(chan struct{}, env.Env.HandlerSemaphoreSize),
		pendingSyncs:      xsync.NewMap[string, *pendingSyncWaiter](),
		syncLocks:         xsync.NewMap[string, *sync.Mutex](),
	}

	for client, proof := range proofs {
		instance.clientBindings.Store(client, proof)
	}
	go instance.startEmitter()

	clients.Range(func(id string, client *whatsmeow.Client) bool {
		jid := ""
		if client.Store != nil && client.Store.ID != nil {
			jid = client.Store.ID.String()
		}
		zap.L().Info("starting event handler", zap.String("id", id), zap.String("jid", jid))
		client.AddEventHandler(instance.handleClient(id, client))
		if callClient, ok := callClients.Load(id); ok {
			instance.attachIncomingCallHandler(id, callClient)
		}
		return true
	})
	runLoadMiauTasks(clientsToConnect, func(client *whatsmeow.Client) {
		if err := client.Connect(); err != nil {
			jid := ""
			if client.Store != nil && client.Store.ID != nil {
				jid = client.Store.ID.String()
			}
			zap.L().Error("failed to connect connected device", zap.Error(err), zap.String("jid", jid))
		}
	})

}

func (s *Whatsmiau) Connect(ctx context.Context, id string, phoneNumber string) (qrCode string, pairingCode string, pairingError string, err error) {
	// Tear down any in-flight QR/pair attempt when the client toggles between
	// QR-only and pairing-code mode. Once whatsmeow's QR channel is open, the
	// underlying session is "in QR mode"; calling PairPhone afterwards still
	// returns a code but WhatsApp later rejects it with "não foi possível
	// conectar". Starting fresh guarantees the session matches the method the
	// user is about to use.
	s.resetIfConnectMethodChanged(ctx, id, phoneNumber)

	client, err := s.generateClient(ctx, id)
	if err != nil {
		return "", "", "", err
	}
	if client == nil {
		return "", "", "", nil
	}

	if qr, ok := s.qrCache.Load(id); ok {
		pc, _ := s.pairingCache.Load(id)
		// A QR is already cached but the pairing code may be missing. This
		// happens when the observer was first started without a phoneNumber
		// (QR-only attempt) or when it is still mid-flight on PairPhone.
		// Request it explicitly so the caller does not race against an earlier
		// observer goroutine.
		// The failure is only reported to callers that asked for a code: a
		// QR-only poll must not carry an error about a pairing it never
		// requested.
		pairingError := ""
		if phoneNumber != "" {
			if pc == "" {
				pc = s.ensurePairingCode(ctx, id, client, phoneNumber)
			}
			pairingError = s.pairingFailure(id)
		}
		return qr, pc, pairingError, nil
	}

	return s.observeAndQrCode(ctx, id, client, phoneNumber)
}

// resetIfConnectMethodChanged destroys an in-progress, not-yet-logged-in client
// when the caller switches between QR-only and pairing-code methods. whatsmeow's
// QR channel opens on the first connect and "locks" the session into QR mode —
// calling PairPhone later still returns a code but WhatsApp refuses the typed
// code. The only reliable way to switch methods is to discard the client and
// start over.
func (s *Whatsmiau) resetIfConnectMethodChanged(ctx context.Context, id, phoneNumber string) {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	previous, hadPrevious := s.connectPhoneNumber.Load(id)
	s.connectPhoneNumber.Store(id, phoneNumber)

	if !hadPrevious || previous == phoneNumber {
		return
	}

	client, ok := s.clients.Load(id)
	if !ok {
		return
	}
	if client.IsLoggedIn() || s.hasSomeDevice(client) {
		return
	}

	zap.L().Info("reset pending connection due to connect method change",
		zap.String("id", id),
		zap.Bool("previous_had_number", previous != ""),
		zap.Bool("current_has_number", phoneNumber != ""),
	)

	// Closing the client also closes its QR channel, which unblocks the
	// observer goroutine and lets its deferred cleanup run.
	client.Disconnect()
	s.cancelPendingPair(id, client)
	s.deleteClient(id)
	s.qrCache.Delete(id)
	s.pairingCache.Delete(id)
	s.pairingErrorCache.Delete(id)
	s.observerRunning.Delete(id)
}

// ensurePairingCode returns the cached pairing code, or requests a fresh one
// from WhatsApp and stores it. Safe to call concurrently with the observer
// goroutine — the per-instance lock plus the cache double-check prevent
// duplicate PairPhone RPCs.
func (s *Whatsmiau) ensurePairingCode(ctx context.Context, id string, client *whatsmeow.Client, phoneNumber string) string {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	if pc, ok := s.pairingCache.Load(id); ok && pc != "" {
		return pc
	}

	code, err := client.PairPhone(ctx, phoneNumber, true, whatsmeow.PairClientChrome, "Chrome (Linux)")
	if !s.attemptAlive(id) {
		zap.L().Debug("discarding pairing result for a torn down attempt", zap.String("id", id))
		return ""
	}
	if err != nil {
		zap.L().Error("failed to request pairing code", zap.String("id", id), zap.Error(err))
		s.pairingErrorCache.Store(id, publicPairingError(err))
		return ""
	}
	s.pairingErrorCache.Delete(id)
	s.pairingCache.Store(id, code)
	return code
}

func (s *Whatsmiau) attemptAlive(id string) bool {
	_, ok := s.qrCache.Load(id)
	return ok
}

func (s *Whatsmiau) pairingFailure(id string) string {
	if code, ok := s.pairingCache.Load(id); ok && code != "" {
		return ""
	}
	reason, _ := s.pairingErrorCache.Load(id)
	return reason
}

func publicPairingError(err error) string {
	if errors.Is(err, whatsmeow.ErrPhoneNumberTooShort) || errors.Is(err, whatsmeow.ErrPhoneNumberIsNotInternational) {
		return "invalid_number"
	}
	return "unavailable"
}

var devicePropsMu sync.Mutex

func setHistorySyncPayload(client *whatsmeow.Client) {
	if client.Store == nil {
		return
	}

	customProps := proto.Clone(store.DeviceProps).(*waCompanionReg.DeviceProps)
	customProps.RequireFullSync = proto.Bool(true)
	if customProps.HistorySyncConfig == nil {
		customProps.HistorySyncConfig = &waCompanionReg.DeviceProps_HistorySyncConfig{}
	}
	customProps.HistorySyncConfig.FullSyncDaysLimit = proto.Uint32(3650)
	customProps.HistorySyncConfig.FullSyncSizeMbLimit = proto.Uint32(51200)
	customProps.HistorySyncConfig.StorageQuotaMb = proto.Uint32(51200)

	client.GetClientPayload = func() *waWa6.ClientPayload {
		devicePropsMu.Lock()
		defer devicePropsMu.Unlock()

		oldProps := store.DeviceProps
		store.DeviceProps = customProps
		payload := client.Store.GetClientPayload()
		store.DeviceProps = oldProps

		return payload
	}
}

func (s *Whatsmiau) generateClient(ctx context.Context, id string) (*whatsmeow.Client, error) {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	client, ok := s.clients.Load(id)
	if !ok {
		instanceList, err := s.repo.List(ctx, id)
		if err != nil {
			return nil, err
		}
		if len(instanceList) == 0 {
			return nil, instances.ErrorNotFound
		}

		device := s.container.NewDevice()

		client = newWhatsmeowClient(device, s.logger)
		if s.bindings != nil {
			i, e := s.bindings.instances.Versioned(ctx, id)
			if e != nil {
				return nil, e
			}
			// A persisted session skipped at restore must not silently enter QR mode.
			if i.RemoteJID != "" {
				jid, e := types.ParseJID(i.RemoteJID)
				if e != nil {
					return nil, e
				}
				saved, e := s.container.GetDevice(ctx, jid)
				if e != nil {
					return nil, e
				}
				if saved != nil {
					return nil, ErrDeviceConflict
				}
			}
			if e = s.recoverPendingPair(ctx, i); e != nil {
				return nil, e
			}
			s.installPairGuard(id, i.Generation, client)
			s.clientBindings.Store(client, models.WebhookBinding{InstanceID: id, Generation: i.Generation})
		}

		if inst := s.getInstanceCached(id); inst != nil && inst.SyncFullHistory {
			setHistorySyncPayload(client)
		}

		s.storeClient(id, client)
	}

	// trying recover existent connection
	if s.hasSomeDevice(client) {
		if instanceFound := s.getInstanceCached(id); instanceFound != nil {
			configProxy(client, instanceFound.ID, instanceFound.InstanceProxy)
		}

		if client.IsConnected() && client.IsLoggedIn() {
			return nil, nil
		}

		// Paired clients connect during startup, restart or login. Whatsmeow
		// owns their retry loop; polling must neither start another loop nor
		// replace valid keys while authentication is still pending.
		return nil, ErrAwaitingConnection
	}

	return client, nil
}

func (s *Whatsmiau) hasSomeDevice(client *whatsmeow.Client) bool {
	noStore := client.Store == nil
	if noStore {
		return false
	}

	noDevice := client.Store.ID == nil
	if noDevice {
		return false
	}

	return true
}

func (s *Whatsmiau) observeConnection(client *whatsmeow.Client, id string, phoneNumber string) {
	existingClient, loaded := s.observerRunning.LoadOrStore(id, client)
	if loaded {
		if existingClient == client {
			zap.L().Debug("observer connection already running for this client", zap.String("id", id))
			return
		}
		zap.L().Warn("replacing stale observer connection", zap.String("id", id))
		s.observerRunning.Store(id, client)
	}

	zap.L().Debug("starting observer connection", zap.String("id", id))
	defer func() {
		zap.L().Debug("stopping observer connection", zap.String("id", id))
		if currentClient, ok := s.observerRunning.Load(id); ok && currentClient == client {
			s.observerRunning.Delete(id)
			s.qrCache.Delete(id)
			s.pairingCache.Delete(id)
			s.pairingErrorCache.Delete(id)
		}
	}()

	ctx, cancel := context.WithTimeout(context.TODO(), time.Minute*2)
	qrChan, err := client.GetQRChannel(ctx)
	if err != nil {
		zap.L().Error("failed to observe QR Code", zap.Error(err))
		return
	}

	if instanceFound := s.getInstance(id); instanceFound != nil {
		configProxy(client, instanceFound.ID, instanceFound.InstanceProxy)
	}
	if err := client.Connect(); err != nil {
		zap.L().Error("failed to connect connected device", zap.Error(err))
		return
	}

	zap.L().Debug("waiting for QR channel event", zap.String("id", id))
	emittedConnecting := false
	pairingRequested := false
	for {
		select {
		case <-ctx.Done(): // QR code expiration
			zap.L().Debug("context ", zap.String("id", id), zap.Error(ctx.Err()))
			// A cancelled observer cannot unlink a saved or replacement device.
			lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
			lock.Lock()
			if current, ok := s.clients.Load(id); ok && current == client && !s.hasSomeDevice(client) {
				client.Disconnect()
				s.cancelPendingPair(id, client)
				s.deleteClient(id)
			}
			lock.Unlock()
			return
		case evt, ok := <-qrChan:
			if !ok || evt.Event == "error" || evt.Event == "timeout" { // closed qr chan
				zap.L().Debug("QR channel closed", zap.String("id", id), zap.Any("evt", evt))
				cancel()
				continue
			}
			zap.L().Debug("received QR channel event", zap.String("id", id), zap.Any("evt", evt))
			if evt.Event == "code" {
				if !emittedConnecting {
					if s.bindings == nil {
						s.emitConnectionUpdate(id, "connecting", 0)
					} else if v, ok := s.clientBindings.Load(client); ok {
						i, err := s.deliveryInstance(v.(models.WebhookBinding))
						if err == nil && i.Webhook.Enabled != nil && *i.Webhook.Enabled {
							s.handleConnectionUpdateEvent(id, i, "connecting", 0, enabledWebhookEvents(i.Webhook))
						}
					}
					emittedConnecting = true
				}
				s.qrCache.Store(id, evt.Code)

				if phoneNumber != "" && !pairingRequested {
					pairingRequested = true
					// Route through ensurePairingCode so that a concurrent
					// fast-path caller (Connect() after the QR is cached)
					// cannot trigger a second PairPhone RPC. WhatsApp
					// invalidates older codes when a new one is issued, so
					// duplicate requests lead to the frontend showing a
					// stale code that WhatsApp rejects with "could not
					// connect".
					s.ensurePairingCode(ctx, id, client, phoneNumber)
				}
				continue
			}

			if evt.Event == "success" || evt.Event == "logged_in" {
				if client.Store.ID == nil {
					zap.L().Error("jid is nil after login", zap.String("id", id), zap.Any("evt", evt))
					cancel()
					continue
				}

				zap.L().Info("device connected successfully", zap.String("id", id))
				if err := s.finishPair(id, client); err != nil {
					bindingAlert("pair_unconfirmed", "")
					client.Disconnect()
					return
				}
				s.qrCache.Delete(id)
				s.pairingCache.Delete(id)
				s.pairingErrorCache.Delete(id)
				return
			}

			zap.L().Error("unknown event", zap.String("id", id), zap.Any("evt", evt))
		}
	}
}

const qrWaitTimeout = 15 * time.Second
const pairingWaitTimeout = 10 * time.Second

func waitForCachedValue(ctx context.Context, cache, abort *xsync.Map[string, string], key string, timeout time.Duration) string {
	if value, ok := cache.Load(key); ok && value != "" {
		return value
	}
	if cacheHasValue(abort, key) {
		return ""
	}

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ticker.C:
			if value, ok := cache.Load(key); ok && value != "" {
				return value
			}
			if cacheHasValue(abort, key) {
				return ""
			}
		case <-timer.C:
			value, _ := cache.Load(key)
			return value
		case <-ctx.Done():
			value, _ := cache.Load(key)
			return value
		}
	}
}

func cacheHasValue(cache *xsync.Map[string, string], key string) bool {
	if cache == nil {
		return false
	}
	_, ok := cache.Load(key)
	return ok
}

func (s *Whatsmiau) observeAndQrCode(ctx context.Context, id string, client *whatsmeow.Client, phoneNumber string) (string, string, string, error) {
	zap.L().Debug("starting observe and qr code", zap.String("id", id))
	go s.observeConnection(client, id, phoneNumber)

	qrCode := waitForCachedValue(ctx, s.qrCache, nil, id, qrWaitTimeout)
	if qrCode == "" {
		zap.L().Debug("no qr code generated within budget", zap.String("id", id))
		return "", "", "", ErrAwaitingQR
	}
	if phoneNumber == "" {
		return qrCode, "", "", nil
	}

	pairingCode := waitForCachedValue(ctx, s.pairingCache, s.pairingErrorCache, id, pairingWaitTimeout)
	if pairingCode == "" {
		zap.L().Debug("pairing code unavailable", zap.String("id", id), zap.String("reason", s.pairingFailure(id)))
	}
	return qrCode, pairingCode, s.pairingFailure(id), nil
}

func (s *Whatsmiau) deleteDeviceIfExists(ctx context.Context, client *whatsmeow.Client) error {
	if client.IsLoggedIn() {
		if err := client.Logout(ctx); err != nil {
			zap.L().Error("failed to logout", zap.Error(err))
			return err
		}
	}

	client.Disconnect()
	if client.Store != nil && client.Store.ID != nil {
		if err := client.Store.Delete(ctx); err != nil {
			zap.L().Error("failed to delete device", zap.Error(err))
			return err
		}
	}

	return nil
}

func (s *Whatsmiau) Status(id string) (Status, error) {
	client, ok := s.clients.Load(id)
	if !ok {
		return Closed, nil
	}

	if client.IsConnected() && client.IsLoggedIn() {
		return Connected, nil
	}

	// If not connected, but we have a QR code, the state is QrCode
	if _, ok := s.qrCache.Load(id); ok && client.IsConnected() {
		return QrCode, nil
	}

	if client.IsLoggedIn() {
		return Connecting, nil
	}

	return Closed, nil
}

func (s *Whatsmiau) Logout(ctx context.Context, id string) error {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	return s.logoutUnlocked(ctx, id)
}

func (s *Whatsmiau) logoutUnlocked(ctx context.Context, id string) error {
	defer s.clearInstanceRuntimeState(id)

	client, ok := s.clients.Load(id)
	if !ok {
		if s.bindings != nil {
			return s.logoutSaved(ctx, id)
		}
		zap.L().Warn("logout: client does not exist", zap.String("id", id))
		return nil
	}

	proof, hasProof := s.clientBindings.Load(client)
	if s.bindings != nil {
		if !hasProof {
			return ErrDeviceConflict
		}
		p := proof.(models.WebhookBinding)
		current, err := s.bindings.instances.Exact(ctx, id)
		if err != nil {
			return err
		}
		if current.Generation != p.Generation {
			return ErrDeviceConflict
		}
		if p.Device != "" {
			receipt, _, err := s.bindings.owned(ctx, current)
			if err != nil {
				return err
			}
			if receipt != p || (current.RemoteJID != p.Device && current.RemoteJID != "") {
				return ErrDeviceConflict
			}
		} else if client.Store != nil && client.Store.ID != nil {
			return ErrDeviceConflict
		}
	}
	if err := s.deleteDeviceIfExists(ctx, client); err != nil {
		return err
	}
	if hasProof && s.bindings != nil {
		if err := s.unlinkBinding(ctx, proof.(models.WebhookBinding)); err != nil {
			return err
		}
	}
	s.deleteClient(id)
	return nil
}

// Delete serializes runtime cleanup and Redis deletion with Connect/Restart.
// Together with conditional Redis updates, this prevents late goroutines from
// recreating an instance key after deletion.
func (s *Whatsmiau) Delete(ctx context.Context, id string) error {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	var generation string
	if s.bindings != nil {
		i, err := s.bindings.instances.Versioned(ctx, id)
		if err != nil {
			return err
		}
		generation = i.Generation
	}
	if err := s.logoutUnlocked(ctx, id); err != nil {
		return err
	}
	if s.bindings != nil {
		return s.bindings.instances.DeleteVersion(ctx, id, generation, false)
	}
	return s.repo.Delete(ctx, id)
}

func (s *Whatsmiau) clearInstanceRuntimeState(id string) {
	s.qrCache.Delete(id)
	s.pairingCache.Delete(id)
	s.pairingErrorCache.Delete(id)
	s.observerRunning.Delete(id)
	s.instanceCache.Delete(id)
	s.connectPhoneNumber.Delete(id)
}

func (s *Whatsmiau) Disconnect(id string) error {
	client, ok := s.clients.Load(id)
	if !ok {
		zap.L().Warn("failed to disconnect (device not loaded)", zap.String("id", id))
		return nil
	}

	client.Disconnect()
	s.qrCache.Delete(id)
	s.pairingCache.Delete(id)
	s.pairingErrorCache.Delete(id)
	return nil
}

func (s *Whatsmiau) Restart(ctx context.Context, id string) error {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	// Load fresh instance from Redis BEFORE destructive ops
	ctxInst, cancel := context.WithTimeout(ctx, time.Second*5)
	defer cancel()
	instances, err := s.repo.List(ctxInst, id)
	if err != nil {
		return fmt.Errorf("failed to load instance %s: %w", id, err)
	}
	if len(instances) == 0 {
		return fmt.Errorf("instance %s not found in redis", id)
	}
	instance := &instances[0]

	oldClient, hadClient := s.clients.Load(id)
	// Find device: old client's Store, or scan SQL store
	var device *store.Device
	if hadClient && oldClient.Store != nil && oldClient.Store.ID != nil {
		device = oldClient.Store
	} else if instance.RemoteJID != "" {
		jid, parseErr := types.ParseJID(instance.RemoteJID)
		if parseErr != nil {
			return fmt.Errorf("failed to parse RemoteJID %s: %w", instance.RemoteJID, parseErr)
		}
		device, err = s.container.GetDevice(ctx, jid)
		if err != nil {
			return fmt.Errorf("failed to get device for %s: %w", instance.RemoteJID, err)
		}
	}

	if device == nil {
		return fmt.Errorf("instance %s has no saved session — connect via QR code first", id)
	}

	var proof models.WebhookBinding
	if s.bindings != nil {
		current, e := s.bindings.instances.Versioned(ctx, id)
		if e != nil {
			return e
		}
		if device.ID == nil || current.RemoteJID != device.ID.String() {
			return ErrDeviceConflict
		}
		proof, e = s.admitDevice(ctx, id, current.Generation, current.RemoteJID, device, "restore")
		if e != nil {
			return e
		}
	}
	// Clean up existing client

	if hadClient {
		oldClient.RemoveEventHandlers()
		oldClient.Disconnect()
		s.deleteClient(id)
	}

	// Clear caches
	s.qrCache.Delete(id)
	s.pairingCache.Delete(id)
	s.pairingErrorCache.Delete(id)
	s.observerRunning.Delete(id)
	s.instanceCache.Delete(id)

	client := newWhatsmeowClient(device, s.logger)
	if s.bindings != nil {
		s.clientBindings.Store(client, proof)
	}
	configProxy(client, instance.ID, instance.InstanceProxy)
	client.AddEventHandler(s.handleClient(id, client))
	s.storeClient(id, client)

	if err := client.Connect(); err != nil {
		zap.L().Error("restart: connect failed", zap.String("id", id), zap.Error(err))
		return err
	}

	zap.L().Info("restart: instance restarted successfully", zap.String("id", id))
	return nil
}

func (s *Whatsmiau) InvalidateInstanceCache(id string) {
	s.instanceCache.Delete(id)
}

func (s *Whatsmiau) ApplyPresence(id string, online bool) {
	client, ok := s.clients.Load(id)
	if !ok || !client.IsConnected() {
		return
	}

	state := types.PresenceUnavailable
	if online {
		state = types.PresenceAvailable
	}
	if err := client.SendPresence(context.Background(), state); err != nil {
		zap.L().Error("failed to send presence", zap.String("instance", id), zap.Error(err))
	}
}

func (s *Whatsmiau) GetJidLid(ctx context.Context, id string, jid types.JID) (string, string) {
	newJid, newLid := s.extractJidLid(ctx, id, jid)
	if strings.HasSuffix(newJid, "@lid") {
		newLid = newJid
	}

	return newJid, newLid
}

func (s *Whatsmiau) extractJidLid(ctx context.Context, id string, jid types.JID) (string, string) {
	client, ok := s.clients.Load(id)
	if !ok || client == nil || client.Store == nil || client.Store.LIDs == nil {
		return jid.ToNonAD().String(), ""
	}

	if jid.Server == types.DefaultUserServer {
		lid, err := client.Store.LIDs.GetLIDForPN(ctx, jid)
		if err != nil {
			zap.L().Warn("failed to get lid from store", zap.String("id", id), zap.Error(err))
		}

		return jid.ToNonAD().String(), lid.ToNonAD().String()
	}

	if jid.Server == types.HiddenUserServer {
		lidString := jid.ToNonAD().String()
		pnJID, err := client.Store.LIDs.GetPNForLID(ctx, jid)
		if err != nil {
			zap.L().Warn("failed to get pn for lid", zap.Stringer("lid", jid), zap.Error(err))
			return jid.ToNonAD().String(), lidString
		}

		if !pnJID.IsEmpty() {
			return pnJID.ToNonAD().String(), lidString
		}

		return lidString, lidString
	}

	return jid.ToNonAD().String(), ""
}
