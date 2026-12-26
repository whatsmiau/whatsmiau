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
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"go.uber.org/zap"
	"golang.org/x/net/context"
	"google.golang.org/protobuf/proto"
)

type Whatsmiau struct {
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

	pairingRefreshes map[string]*pairingRefresh
	pairingFlights   map[string]*pairingFlight
	pairingRefreshMu sync.Mutex

	// pairPhone replaces client.PairPhone in tests; nil uses the real client.
	pairPhone func(ctx context.Context, client *whatsmeow.Client, phone string, showPushNotification bool) (string, error)

	// undecryptableSeen keeps messages.undecryptable to one webhook per message (the zero value works).
	undecryptableSeen undecryptableDedupe
	// recoveredSeen keeps a recovered message to one messages.upsert (see recoveredDedupe).
	recoveredSeen recoveredDedupe
	// groupCalls keeps the IDs of recent group calls (see isGroupCall).
	groupCalls undecryptableDedupe

	// instanceReads holds the reads in progress of each instance, so that one
	// started before an update does not put the old settings back in the cache.
	instanceReads   map[string]map[*instanceRead]struct{}
	instanceCacheMu sync.Mutex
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
	// Ask the phone for messages that arrive unavailable or fail to decrypt.
	client.AutomaticMessageRerequestFromPhone = env.Env.MessageRerequestFromPhone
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
	instanceList, err := repo.List(ctx, "")
	if err != nil {
		zap.L().Fatal("failed to list instances", zap.Error(err))
	}

	instanceByRemoteJid := make(map[string]models.Instance)
	for _, inst := range instanceList {
		if len(inst.RemoteJID) <= 0 {
			continue
		}

		instanceByRemoteJid[inst.RemoteJID] = inst
	}

	clients := xsync.NewMap[string, *whatsmeow.Client]()
	callClients := xsync.NewMap[string, *meowcaller.Client]()
	callBridges := xsync.NewMap[string, *callBridge]()

	clientLog := waLog.Stdout("Client", level, false)
	clientsToConnect := make([]*whatsmeow.Client, 0, len(deviceStore))
	for _, device := range deviceStore {
		client := newWhatsmeowClient(device, clientLog)
		if client.Store.ID == nil {
			zap.L().Error("device without id on db", zap.Any("device", device))
			continue
		}

		instanceFound, ok := instanceByRemoteJid[client.Store.ID.String()]
		if ok {
			configProxy(client, instanceFound.ID, instanceFound.InstanceProxy)
			if env.Env.CallsEnabled {
				callClients.Store(instanceFound.ID, newCallClient(client))
			}
			clients.Store(instanceFound.ID, client)
			clientsToConnect = append(clientsToConnect, client)
			continue
		}

		if err := client.Logout(context.TODO()); err != nil {
			jid := ""
			if client.Store != nil && client.Store.ID != nil {
				jid = client.Store.ID.String()
			}
			zap.L().Error("failed to logout", zap.Error(err), zap.String("jid", jid))
		}
		client.Disconnect()
		if client.Store != nil && client.Store.ID != nil {
			if err := client.Store.Delete(context.Background()); err != nil {
				zap.L().Error("failed to delete device", zap.Error(err))
			}
		}
	}

	runLoadMiauTasks(clientsToConnect, func(client *whatsmeow.Client) {
		if err := client.Connect(); err != nil {
			jid := ""
			if client.Store != nil && client.Store.ID != nil {
				jid = client.Store.ID.String()
			}
			zap.L().Error("failed to connect connected device", zap.Error(err), zap.String("jid", jid))
		}
	})

	storage, err := filestorage.New(ctx, env.Env)
	if err != nil {
		zap.L().Panic("failed to create media storage", zap.Error(err))
	}

	instance = &Whatsmiau{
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
		groupCalls:        undecryptableDedupe{ttl: groupCallTTL},
	}

	go instance.startEmitter()

	clients.Range(func(id string, client *whatsmeow.Client) bool {
		// Store.ID can become nil between Connect() above and this Range when the
		// server sends a logout/conflict event during the async connect.
		jid := ""
		if client.Store != nil && client.Store.ID != nil {
			jid = client.Store.ID.String()
		}
		zap.L().Info("stating event handler", zap.String("id", id), zap.String("jid", jid))
		client.AddEventHandler(instance.handleClient(id, client))
		if callClient, ok := callClients.Load(id); ok {
			instance.attachIncomingCallHandler(id, callClient)
		}
		return true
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
	if client.IsLoggedIn() {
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
	if err := s.deleteDeviceIfExists(ctx, client); err != nil {
		zap.L().Error("failed to delete device on method change", zap.String("id", id), zap.Error(err))
	}
	s.clients.Delete(id)
	s.qrCache.Delete(id)
	s.pairingCache.Delete(id)
	s.pairingErrorCache.Delete(id)
	s.observerRunning.Delete(id)
	s.forgetPairingRefresh(id)
}

// ensurePairingCode returns the cached pairing code, or requests a fresh one
// from WhatsApp and stores it. Safe to call concurrently with the observer
// goroutine and with a refresh: one PairPhone call is in flight per attempt
// at a time, and the others wait for its code with their own context.
func (s *Whatsmiau) ensurePairingCode(ctx context.Context, id string, client *whatsmeow.Client, phoneNumber string) string {
	code, _ := s.obtainPairingCode(ctx, id, client, phoneNumber, nil)
	return code
}

// obtainPairingCode serves the cached code or requests one. A connect request
// passes a nil refresh and keeps trying while its attempt lives, unless a
// manual refresh arrives meanwhile: that one is left to the next request. An
// automatic refresh passes itself and gives up once it is no longer the
// attempt's latest refresh. It reports whether it called PairPhone.
func (s *Whatsmiau) obtainPairingCode(ctx context.Context, id string, client *whatsmeow.Client, phoneNumber string, automatic *pairingRefresh) (string, bool) {
	requested := false
	var initial *pairingRefresh
	first := true
	unlock := func() {
		if automatic != nil {
			automatic.scheduled = false
		}
		s.pairingRefreshMu.Unlock()
	}
	for {
		s.pairingRefreshMu.Lock()
		if !s.pairingAttemptOwnedBy(id, client) {
			unlock()
			zap.L().Debug("not requesting a pairing code for a torn down attempt", zap.String("id", id))
			return "", requested
		}
		refresh := s.pairingRefreshFor(id, client)
		if automatic != nil && refresh != automatic {
			unlock()
			return "", requested
		}
		if first {
			initial, first = refresh, false
		} else if automatic == nil && refresh != nil && refresh != initial && refresh.manual {
			unlock()
			zap.L().Debug("leaving a manual pairing code refresh to the next connect request", zap.String("id", id))
			return "", requested
		}
		if pc, ok := s.pairingCache.Load(id); ok && pc != "" {
			unlock()
			return pc, requested
		}
		if flight := s.pairingFlights[id]; flight != nil && flight.client == client {
			s.pairingRefreshMu.Unlock()
			select {
			case <-flight.done:
				continue
			case <-ctx.Done():
				s.pairingRefreshMu.Lock()
				unlock()
				return "", requested
			}
		}
		flight := &pairingFlight{client: client, done: make(chan struct{})}
		if s.pairingFlights == nil {
			s.pairingFlights = map[string]*pairingFlight{}
		}
		s.pairingFlights[id] = flight
		s.pairingRefreshMu.Unlock()

		showPushNotification := refresh == nil || refresh.manual
		code, err := s.requestPairingCode(ctx, client, phoneNumber, showPushNotification)
		requested = true

		s.pairingRefreshMu.Lock()
		if s.pairingFlights[id] == flight {
			delete(s.pairingFlights, id)
		}
		close(flight.done)
		owned := s.pairingAttemptOwnedBy(id, client)
		if !owned || s.pairingRefreshFor(id, client) != refresh {
			// The code was rejected on the phone meanwhile, or the attempt ended.
			zap.L().Debug("discarding a pairing code requested before a change", zap.String("id", id))
			if owned && automatic == nil {
				s.pairingRefreshMu.Unlock()
				continue
			}
			unlock()
			return "", requested
		}
		if err != nil {
			s.pairingErrorCache.Store(id, publicPairingError(err))
			unlock()
			zap.L().Error("failed to request pairing code", zap.String("id", id), zap.Bool("refresh", refresh != nil), zap.Error(err))
			return "", requested
		}
		if refresh != nil {
			delete(s.pairingRefreshes, id)
		}
		s.pairingErrorCache.Delete(id)
		s.pairingCache.Store(id, code)
		unlock()
		return code, requested
	}
}

func (s *Whatsmiau) requestPairingCode(ctx context.Context, client *whatsmeow.Client, phoneNumber string, showPushNotification bool) (string, error) {
	if s.pairPhone != nil {
		return s.pairPhone(ctx, client, phoneNumber, showPushNotification)
	}
	return client.PairPhone(ctx, phoneNumber, showPushNotification, whatsmeow.PairClientChrome, "Chrome (Linux)")
}

type pairingRefresh struct {
	client *whatsmeow.Client
	manual bool
	// scheduled is set while the automatic refresh's goroutine runs.
	scheduled bool
}

// pairingFlight is a PairPhone call in flight for one pairing attempt; done
// is closed when it ends.
type pairingFlight struct {
	client *whatsmeow.Client
	done   chan struct{}
}

// pairingRefreshFor returns the refresh of client's attempt. The caller holds
// pairingRefreshMu.
func (s *Whatsmiau) pairingRefreshFor(id string, client *whatsmeow.Client) *pairingRefresh {
	if refresh := s.pairingRefreshes[id]; refresh != nil && refresh.client == client {
		return refresh
	}
	return nil
}

// clearPairingRefresh forgets client's refresh when its attempt ends, so a new
// attempt does not inherit it.
func (s *Whatsmiau) clearPairingRefresh(id string, client *whatsmeow.Client) {
	s.pairingRefreshMu.Lock()
	defer s.pairingRefreshMu.Unlock()
	if s.pairingRefreshFor(id, client) != nil {
		delete(s.pairingRefreshes, id)
	}
}

// forgetPairingRefresh drops id's refresh and pairing result on a teardown.
// Call it after removing the observer and the QR code: a request that checked
// the attempt before that may have published its result since, and the next
// attempt would serve it.
func (s *Whatsmiau) forgetPairingRefresh(id string) {
	s.pairingRefreshMu.Lock()
	defer s.pairingRefreshMu.Unlock()
	delete(s.pairingRefreshes, id)
	s.pairingCache.Delete(id)
	s.pairingErrorCache.Delete(id)
}

func (s *Whatsmiau) pairCodeRefreshHandler(ctx context.Context, id string, client *whatsmeow.Client, phoneNumber string) whatsmeow.EventHandler {
	return func(evt any) {
		event, ok := evt.(*events.PairCodeRefresh)
		if !ok {
			return
		}
		if refresh := s.startPairingRefresh(id, client, event.ForceManualRefresh); refresh != nil {
			// PairPhone waits for an IQ response: keep it off the event handler.
			go s.runPairingRefresh(ctx, id, client, phoneNumber, refresh)
		}
	}
}

func (s *Whatsmiau) startPairingRefresh(id string, client *whatsmeow.Client, manual bool) *pairingRefresh {
	s.pairingRefreshMu.Lock()
	defer s.pairingRefreshMu.Unlock()

	if !s.pairingAttemptOwnedBy(id, client) {
		zap.L().Debug("ignoring pairing code refresh for a torn down attempt", zap.String("id", id))
		return nil
	}
	if current := s.pairingRefreshFor(id, client); !manual && current != nil && current.scheduled {
		return nil
	}

	s.pairingCache.Delete(id)
	s.pairingErrorCache.Delete(id)
	refresh := &pairingRefresh{client: client, manual: manual, scheduled: !manual}
	if s.pairingRefreshes == nil {
		s.pairingRefreshes = map[string]*pairingRefresh{}
	}
	s.pairingRefreshes[id] = refresh
	if manual {
		zap.L().Info("pairing code refresh left to the next connect request", zap.String("id", id))
		return nil
	}
	return refresh
}

// runPairingRefresh requests the code of an automatic refresh, unless the
// attempt ended or another PairCodeRefresh replaced it before or meanwhile.
// A failure is reported, and the next connect request retries silently.
func (s *Whatsmiau) runPairingRefresh(ctx context.Context, id string, client *whatsmeow.Client, phoneNumber string, refresh *pairingRefresh) {
	if code, requested := s.obtainPairingCode(ctx, id, client, phoneNumber, refresh); code != "" && requested {
		zap.L().Info("pairing code refreshed", zap.String("id", id))
	}
}

// pairingAttemptOwnedBy reports whether client is still the one pairing id.
func (s *Whatsmiau) pairingAttemptOwnedBy(id string, client *whatsmeow.Client) bool {
	current, ok := s.observerRunning.Load(id)
	return ok && current == client && s.attemptAlive(id)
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
			s.clearPairingRefresh(id, client)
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
	if phoneNumber != "" {
		refreshHandler := client.AddEventHandler(s.pairCodeRefreshHandler(ctx, id, client, phoneNumber))
		defer client.RemoveEventHandler(refreshHandler)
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
			if err := s.deleteDeviceIfExists(context.TODO(), client); err != nil {
				zap.L().Error("failed to hard logout", zap.String("id", id), zap.Error(err))
			}
			s.deleteClient(id)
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
					s.emitConnectionUpdate(id, "connecting", 0)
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
				client.RemoveEventHandlers()
				client.AddEventHandler(s.handleClient(id, client))
				if _, err := s.repo.Update(context.Background(), id, &models.Instance{
					RemoteJID: client.Store.ID.String(),
				}); err != nil {
					zap.L().Error("failed to update instance after login", zap.Error(err))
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
		zap.L().Warn("logout: client does not exist", zap.String("id", id))
		return nil
	}

	s.deleteClient(id)
	if err := s.deleteDeviceIfExists(ctx, client); err != nil {
		return err
	}
	return nil
}

// Delete serializes runtime cleanup and Redis deletion with Connect/Restart.
// Together with conditional Redis updates, this prevents late goroutines from
// recreating an instance key after deletion.
func (s *Whatsmiau) Delete(ctx context.Context, id string) error {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	if err := s.logoutUnlocked(ctx, id); err != nil {
		return err
	}
	err := s.repo.Delete(ctx, id)
	// An event may have cached it again since the logout.
	s.InvalidateInstanceCache(id)
	return err
}

func (s *Whatsmiau) clearInstanceRuntimeState(id string) {
	s.qrCache.Delete(id)
	s.pairingCache.Delete(id)
	s.pairingErrorCache.Delete(id)
	s.observerRunning.Delete(id)
	s.forgetPairingRefresh(id)
	s.InvalidateInstanceCache(id)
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

	// Clean up existing client
	oldClient, hadClient := s.clients.Load(id)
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
	s.forgetPairingRefresh(id)
	s.InvalidateInstanceCache(id)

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

	client := newWhatsmeowClient(device, s.logger)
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
	s.instanceCacheMu.Lock()
	defer s.instanceCacheMu.Unlock()
	for read := range s.instanceReads[id] {
		read.crossed = true
	}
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
