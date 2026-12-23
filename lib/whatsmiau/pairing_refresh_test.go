package whatsmiau

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/models"
)

const (
	refreshTestID    = "instance"
	refreshTestPhone = "5511999999999"
)

// fakePairPhone stands in for client.PairPhone. Each call takes the next
// result; a call whose result has a gate waits for it to close.
type fakePairPhone struct {
	mu      sync.Mutex
	pushes  []bool
	results []fakePairResult
	entered chan struct{}
}

type fakePairResult struct {
	code string
	err  error
	gate chan struct{}
}

func (f *fakePairPhone) call(ctx context.Context, _ *whatsmeow.Client, phone string, push bool) (string, error) {
	f.mu.Lock()
	if phone != refreshTestPhone {
		f.mu.Unlock()
		return "", errors.New("unexpected phone " + phone)
	}
	f.pushes = append(f.pushes, push)
	result := fakePairResult{code: "NEXT-CODE"}
	if len(f.results) > 0 {
		result, f.results = f.results[0], f.results[1:]
	}
	f.mu.Unlock()
	if f.entered != nil {
		f.entered <- struct{}{}
	}
	if result.gate != nil {
		select {
		case <-result.gate:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return result.code, result.err
}

func (f *fakePairPhone) calls() []bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]bool(nil), f.pushes...)
}

func newRefreshTestClient() *whatsmeow.Client {
	device := &store.Device{}
	device.SetAllStores(&store.NoopStore{})
	return whatsmeow.NewClient(device, nil)
}

// refreshTestService is a service in the middle of a code pairing observed
// with the returned client and showing the code "OLD1-CODE", which the phone
// is about to reject.
func refreshTestService(t *testing.T, results ...fakePairResult) (*Whatsmiau, *whatsmeow.Client, *fakePairPhone) {
	t.Helper()
	client := newRefreshTestClient()

	fake := &fakePairPhone{results: results}
	service := &Whatsmiau{
		clients:            xsync.NewMap[string, *whatsmeow.Client](),
		qrCache:            xsync.NewMap[string, string](),
		pairingCache:       xsync.NewMap[string, string](),
		pairingErrorCache:  xsync.NewMap[string, string](),
		observerRunning:    xsync.NewMap[string, *whatsmeow.Client](),
		lockConnection:     xsync.NewMap[string, *sync.Mutex](),
		connectPhoneNumber: xsync.NewMap[string, string](),
		pairPhone:          fake.call,
	}
	service.clients.Store(refreshTestID, client)
	service.connectPhoneNumber.Store(refreshTestID, refreshTestPhone)
	service.observerRunning.Store(refreshTestID, client)
	service.qrCache.Store(refreshTestID, "qr")
	service.pairingCache.Store(refreshTestID, "OLD1-CODE")
	return service, client, fake
}

// deliverRefresh hands a PairCodeRefresh to the observer's handler and runs
// the automatic refresh it starts, if any, to completion.
func deliverRefresh(service *Whatsmiau, client *whatsmeow.Client, manual bool) {
	if refresh := service.startPairingRefresh(refreshTestID, client, manual); refresh != nil {
		service.runPairingRefresh(context.Background(), refreshTestID, client, refreshTestPhone, refresh)
	}
}

func connectForCode(t *testing.T, service *Whatsmiau, ctx context.Context) (string, string) {
	t.Helper()
	qr, code, pairingError, err := service.Connect(ctx, refreshTestID, refreshTestPhone)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if qr != "qr" {
		t.Fatalf("Connect qr = %q, want the cached one", qr)
	}
	return code, pairingError
}

func assertPushes(t *testing.T, fake *fakePairPhone, want ...bool) {
	t.Helper()
	got := fake.calls()
	if len(got) != len(want) {
		t.Fatalf("PairPhone push flags = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("PairPhone push flags = %v, want %v", got, want)
		}
	}
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPairCodeRefreshDropsTheRejectedCodeBeforeTheHandlerReturns(t *testing.T) {
	for _, manual := range []bool{false, true} {
		name := map[bool]string{false: "automatic", true: "manual"}[manual]
		t.Run(name, func(t *testing.T) {
			gate := make(chan struct{})
			service, client, fake := refreshTestService(t, fakePairResult{code: "NEW2-CODE", gate: gate})
			handler := service.pairCodeRefreshHandler(context.Background(), refreshTestID, client, refreshTestPhone)

			handler(&events.PairCodeRefresh{ForceManualRefresh: manual})

			if code, ok := service.pairingCache.Load(refreshTestID); ok {
				t.Fatalf("rejected code %q still cached when the handler returned", code)
			}
			served := make(chan string, 1)
			go func() {
				_, code, _, _ := service.Connect(context.Background(), refreshTestID, refreshTestPhone)
				served <- code
			}()
			if !manual {
				select {
				case code := <-served:
					t.Fatalf("Connect returned %q before the refreshed code was ready", code)
				case <-time.After(50 * time.Millisecond):
				}
			}
			close(gate)

			if code := <-served; code != "NEW2-CODE" {
				t.Fatalf("Connect served %q, want NEW2-CODE", code)
			}
			// One code: silent for the automatic refresh, notified for the manual one.
			assertPushes(t, fake, manual)
		})
	}
}

func TestPairCodeRefreshManualAfterAutomaticWins(t *testing.T) {
	t.Run("before the automatic request runs", func(t *testing.T) {
		service, client, fake := refreshTestService(t, fakePairResult{code: "PUSH-CODE"})

		automatic := service.startPairingRefresh(refreshTestID, client, false)
		if service.startPairingRefresh(refreshTestID, client, true) != nil {
			t.Fatal("a manual refresh must not request a code by itself")
		}
		service.runPairingRefresh(context.Background(), refreshTestID, client, refreshTestPhone, automatic)

		if code, ok := service.pairingCache.Load(refreshTestID); ok {
			t.Fatalf("cached %q, want the manual refresh to leave no code", code)
		}
		if code, _ := connectForCode(t, service, context.Background()); code != "PUSH-CODE" {
			t.Fatalf("Connect served %q, want PUSH-CODE", code)
		}
		// The replaced automatic refresh requests nothing.
		assertPushes(t, fake, true)
	})

	t.Run("while the automatic request is in flight", func(t *testing.T) {
		gate := make(chan struct{})
		service, client, fake := refreshTestService(t, fakePairResult{code: "AUTO-CODE", gate: gate}, fakePairResult{code: "PUSH-CODE"})
		fake.entered = make(chan struct{}, 2)

		automatic := service.startPairingRefresh(refreshTestID, client, false)
		finished := make(chan struct{})
		go func() {
			service.runPairingRefresh(context.Background(), refreshTestID, client, refreshTestPhone, automatic)
			close(finished)
		}()
		<-fake.entered
		service.startPairingRefresh(refreshTestID, client, true)
		close(gate)
		<-finished

		if code, ok := service.pairingCache.Load(refreshTestID); ok {
			t.Fatalf("cached %q, want the manual refresh to leave no code", code)
		}
		if code, _ := connectForCode(t, service, context.Background()); code != "PUSH-CODE" {
			t.Fatalf("Connect served %q, want PUSH-CODE", code)
		}
		assertPushes(t, fake, false, true)
	})
}

func TestPairCodeRefreshCoalescesNoticesForTheSameCode(t *testing.T) {
	gate := make(chan struct{})
	service, client, fake := refreshTestService(t, fakePairResult{code: "NEW2-CODE", gate: gate}, fakePairResult{code: "NEW3-CODE"})
	fake.entered = make(chan struct{}, 2)
	handler := service.pairCodeRefreshHandler(context.Background(), refreshTestID, client, refreshTestPhone)

	handler(&events.PairCodeRefresh{})
	<-fake.entered
	handler(&events.PairCodeRefresh{})
	close(gate)
	waitFor(t, "the refreshed code", func() bool { code, _ := service.pairingCache.Load(refreshTestID); return code == "NEW2-CODE" })
	assertPushes(t, fake, false)

	// A wrong code typed after the new one was delivered refreshes it again.
	handler(&events.PairCodeRefresh{})
	waitFor(t, "the second refreshed code", func() bool { code, _ := service.pairingCache.Load(refreshTestID); return code == "NEW3-CODE" })
	assertPushes(t, fake, false, false)
}

func TestPairCodeRefreshDoesNotHoldTheConnectionLock(t *testing.T) {
	gate := make(chan struct{})
	defer close(gate)
	service, client, fake := refreshTestService(t, fakePairResult{code: "NEW2-CODE", gate: gate})
	fake.entered = make(chan struct{}, 1)

	service.pairCodeRefreshHandler(context.Background(), refreshTestID, client, refreshTestPhone)(&events.PairCodeRefresh{})
	<-fake.entered

	// A connect request whose deadline passes stops waiting for the refresh.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	returned := make(chan string, 1)
	go func() {
		_, code, _, _ := service.Connect(ctx, refreshTestID, refreshTestPhone)
		returned <- code
	}()
	select {
	case code := <-returned:
		if code != "" {
			t.Fatalf("cancelled Connect served %q", code)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled Connect still waits for the refresh")
	}

	// Switching to QR tears the attempt down without waiting for the refresh.
	reset := make(chan struct{})
	go func() {
		service.resetIfConnectMethodChanged(context.Background(), refreshTestID, "")
		close(reset)
	}()
	select {
	case <-reset:
	case <-time.After(time.Second):
		t.Fatal("switching the connect method waits for the refresh")
	}
}

func TestPairCodeRefreshResultOfAnEndedAttemptIsDiscarded(t *testing.T) {
	gate := make(chan struct{})
	service, client, fake := refreshTestService(t, fakePairResult{code: "NEW2-CODE", gate: gate})
	fake.entered = make(chan struct{}, 1)

	refresh := service.startPairingRefresh(refreshTestID, client, false)
	finished := make(chan struct{})
	go func() {
		service.runPairingRefresh(context.Background(), refreshTestID, client, refreshTestPhone, refresh)
		close(finished)
	}()
	<-fake.entered
	// The observer stops, as it does when the attempt is torn down.
	service.observerRunning.Delete(refreshTestID)
	service.qrCache.Delete(refreshTestID)
	service.clearPairingRefresh(refreshTestID, client)
	close(gate)
	<-finished

	if code, ok := service.pairingCache.Load(refreshTestID); ok {
		t.Fatalf("cached %q for an attempt that ended", code)
	}
}

func TestPairCodeRefreshIgnoresAttemptsThatEnded(t *testing.T) {
	tests := map[string]func(*Whatsmiau){
		"attempt torn down": func(s *Whatsmiau) { s.qrCache.Delete(refreshTestID) },
		"observer stopped":  func(s *Whatsmiau) { s.observerRunning.Delete(refreshTestID) },
		"another client":    func(s *Whatsmiau) { s.observerRunning.Store(refreshTestID, &whatsmeow.Client{}) },
	}
	for name, end := range tests {
		t.Run(name, func(t *testing.T) {
			service, client, fake := refreshTestService(t)
			end(service)

			deliverRefresh(service, client, false)

			if code, _ := service.pairingCache.Load(refreshTestID); code != "OLD1-CODE" {
				t.Fatalf("cached code = %q, want it untouched", code)
			}
			assertPushes(t, fake)
		})
	}
}

func TestPairCodeRefreshFailureIsRetriedSilently(t *testing.T) {
	timeout := errors.New("info query timed out")

	t.Run("retry succeeds", func(t *testing.T) {
		service, client, fake := refreshTestService(t, fakePairResult{err: timeout}, fakePairResult{code: "NEW2-CODE"})

		deliverRefresh(service, client, false)
		if got := service.pairingFailure(refreshTestID); got != "unavailable" {
			t.Fatalf("pairingFailure = %q, want unavailable", got)
		}

		code, pairingError := connectForCode(t, service, context.Background())
		if code != "NEW2-CODE" || pairingError != "" {
			t.Fatalf("Connect = %q, %q; want NEW2-CODE without error", code, pairingError)
		}
		assertPushes(t, fake, false, false)
	})

	t.Run("retry fails", func(t *testing.T) {
		service, client, fake := refreshTestService(t, fakePairResult{err: timeout}, fakePairResult{err: timeout}, fakePairResult{code: "NEW2-CODE"})

		deliverRefresh(service, client, false)
		code, pairingError := connectForCode(t, service, context.Background())
		if code != "" || pairingError != "unavailable" {
			t.Fatalf("Connect = %q, %q; want no code and unavailable", code, pairingError)
		}
		// The next request still retries without a notification.
		if code, _ := connectForCode(t, service, context.Background()); code != "NEW2-CODE" {
			t.Fatalf("Connect served %q, want NEW2-CODE", code)
		}
		assertPushes(t, fake, false, false, false)
	})
}

func TestPairCodeRefreshIsNotInheritedByTheNextAttempt(t *testing.T) {
	service, client, fake := refreshTestService(t, fakePairResult{err: errors.New("info query timed out")}, fakePairResult{code: "FIRST-CODE"})
	deliverRefresh(service, client, false)

	// The attempt ends and a new one starts with another client.
	service.clearPairingRefresh(refreshTestID, client)
	next := newRefreshTestClient()
	service.clients.Store(refreshTestID, next)
	service.observerRunning.Store(refreshTestID, next)
	service.pairingErrorCache.Delete(refreshTestID)

	if code := service.ensurePairingCode(context.Background(), refreshTestID, next, refreshTestPhone); code != "FIRST-CODE" {
		t.Fatalf("ensurePairingCode = %q, want FIRST-CODE", code)
	}
	// The new attempt's first code notifies the phone like any first code.
	assertPushes(t, fake, false, true)
}

func TestPairCodeRefreshHandlerOnlyActsOnRefreshEvents(t *testing.T) {
	service, client, fake := refreshTestService(t)
	handler := service.pairCodeRefreshHandler(context.Background(), refreshTestID, client, refreshTestPhone)

	handler(&events.QR{Codes: []string{"qr"}})
	handler(&events.PairSuccess{})

	if code, _ := service.pairingCache.Load(refreshTestID); code != "OLD1-CODE" {
		t.Fatalf("cached code = %q, want it untouched", code)
	}
	assertPushes(t, fake)
}

// PairPhone keeps the linking state of its last answer inside the client. An
// automatic refresh that arrives while a connect request is asking for a code
// must wait for that call, so the code it publishes is the one the client
// will verify.
func TestPairCodeRefreshNeverOverlapsAnotherPairPhoneCall(t *testing.T) {
	gate := make(chan struct{})
	service, client, fake := refreshTestService(t, fakePairResult{code: "PUSH-CODE", gate: gate}, fakePairResult{code: "AUTO-CODE"})
	fake.entered = make(chan struct{}, 2)

	// A manual refresh leaves the next code to a connect request, which asks for it.
	deliverRefresh(service, client, true)
	connected := make(chan string, 1)
	go func() {
		_, code, _, _ := service.Connect(context.Background(), refreshTestID, refreshTestPhone)
		connected <- code
	}()
	<-fake.entered

	// The code typed on the phone is rejected again while that call is in flight.
	service.pairCodeRefreshHandler(context.Background(), refreshTestID, client, refreshTestPhone)(&events.PairCodeRefresh{})
	select {
	case <-fake.entered:
		t.Fatal("the automatic refresh called PairPhone while another call was in flight")
	case <-time.After(100 * time.Millisecond):
	}

	close(gate)
	<-fake.entered
	waitFor(t, "the automatic refresh to publish its code", func() bool {
		code, _ := service.pairingCache.Load(refreshTestID)
		return code == "AUTO-CODE"
	})
	// The connect request's code was rejected meanwhile: it serves the refreshed one.
	if code := <-connected; code != "AUTO-CODE" {
		t.Fatalf("Connect served %q, want AUTO-CODE", code)
	}
	assertPushes(t, fake, true, false)
}

// A manual refresh asks for a new user request: connect requests that started
// before it must not consume it, whether they hold the PairPhone call or wait
// for it.
func TestPairCodeManualRefreshIsLeftToALaterConnect(t *testing.T) {
	for name, firstManual := range map[string]bool{"after a manual refresh": true, "during a first code": false} {
		for _, waiting := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "", true: " with a waiting request"}[waiting], func(t *testing.T) {
				gate := make(chan struct{})
				service, client, fake := refreshTestService(t, fakePairResult{code: "PUSH-CODE", gate: gate}, fakePairResult{code: "NEXT-PUSH"})
				fake.entered = make(chan struct{}, 4)
				if firstManual {
					deliverRefresh(service, client, true)
				} else {
					service.pairingCache.Delete(refreshTestID)
				}

				served := make(chan string, 2)
				connect := func(ctx context.Context) {
					_, code, _, _ := service.Connect(ctx, refreshTestID, refreshTestPhone)
					served <- code
				}
				go connect(context.Background())
				<-fake.entered
				requests := 1
				if waiting {
					ctx := &doneSignalContext{Context: context.Background(), waiting: make(chan struct{})}
					go connect(ctx)
					// The request reads Done only once it waits for the flight.
					select {
					case <-ctx.waiting:
					case <-time.After(2 * time.Second):
						t.Fatal("the second connect request never waited for the call in flight")
					}
					requests++
				}

				deliverRefresh(service, client, true)
				close(gate)
				for range requests {
					select {
					case code := <-served:
						if code != "" {
							t.Fatalf("a connect request older than the manual refresh served %q", code)
						}
					case <-time.After(2 * time.Second):
						t.Fatal("a connect request did not return")
					}
				}
				assertPushes(t, fake, true)

				if code, _ := connectForCode(t, service, context.Background()); code != "NEXT-PUSH" {
					t.Fatalf("the next Connect served %q, want NEXT-PUSH", code)
				}
				assertPushes(t, fake, true, true)
			})
		}
	}
}

// doneSignalContext closes waiting the first time Done is read.
type doneSignalContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *doneSignalContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestPairCodeRequestWaitHonoursTheDeadline(t *testing.T) {
	gate := make(chan struct{})
	defer close(gate)
	service, client, fake := refreshTestService(t, fakePairResult{code: "PUSH-CODE", gate: gate})
	fake.entered = make(chan struct{}, 2)

	// A manual refresh: the first connect request asks for the code and is held.
	deliverRefresh(service, client, true)
	go service.Connect(context.Background(), refreshTestID, refreshTestPhone)
	<-fake.entered

	// A second connect request stops waiting at its own deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	returned := make(chan string, 1)
	go func() {
		_, code, _, _ := service.Connect(ctx, refreshTestID, refreshTestPhone)
		returned <- code
	}()
	select {
	case code := <-returned:
		if code != "" {
			t.Fatalf("cancelled Connect served %q", code)
		}
	case <-time.After(time.Second):
		t.Fatal("a connect request waiting for the manual code ignores its deadline")
	}
	assertPushes(t, fake, true)
}

func TestPairCodeRefreshScheduledBeforeATeardownRequestsNothing(t *testing.T) {
	for name, teardown := range map[string]func(*Whatsmiau){
		"logout":                func(service *Whatsmiau) { service.clearInstanceRuntimeState(refreshTestID) },
		"connect method change": func(service *Whatsmiau) { service.resetIfConnectMethodChanged(context.Background(), refreshTestID, "") },
		"refresh forgotten":     func(service *Whatsmiau) { service.forgetPairingRefresh(refreshTestID) },
	} {
		t.Run(name, func(t *testing.T) {
			service, client, fake := refreshTestService(t)
			service.instanceCache = xsync.NewMap[string, models.Instance]()

			refresh := service.startPairingRefresh(refreshTestID, client, false)
			teardown(service)
			service.runPairingRefresh(context.Background(), refreshTestID, client, refreshTestPhone, refresh)

			assertPushes(t, fake)
			if code, ok := service.pairingCache.Load(refreshTestID); ok {
				t.Fatalf("cached %q after the attempt ended", code)
			}
		})
	}
}

// A request checks its attempt and publishes the result under
// pairingRefreshMu. A teardown that runs in between must not leave that result
// for the next attempt, which would serve a dead code.
func TestPairCodePublishedDuringATeardownIsNotLeftBehind(t *testing.T) {
	for name, teardown := range map[string]func(*Whatsmiau){
		"connect method change": func(service *Whatsmiau) {
			service.resetIfConnectMethodChanged(context.Background(), refreshTestID, "")
		},
		"instance runtime state": func(service *Whatsmiau) { service.clearInstanceRuntimeState(refreshTestID) },
	} {
		t.Run(name, func(t *testing.T) {
			service, client, _ := refreshTestService(t)
			service.instanceCache = xsync.NewMap[string, models.Instance]()

			// The request found its attempt alive and is about to publish.
			service.pairingRefreshMu.Lock()
			if !service.pairingAttemptOwnedBy(refreshTestID, client) {
				service.pairingRefreshMu.Unlock()
				t.Fatal("setup: the attempt is not alive")
			}
			finished := make(chan struct{})
			go func() {
				teardown(service)
				close(finished)
			}()
			// The observer is the last entry removed before the mutex is needed.
			deadline := time.Now().Add(2 * time.Second)
			for {
				if _, running := service.observerRunning.Load(refreshTestID); !running {
					break
				}
				if time.Now().After(deadline) {
					service.pairingRefreshMu.Unlock()
					t.Fatal("the teardown did not remove the observer")
				}
				time.Sleep(time.Millisecond)
			}
			service.pairingCache.Store(refreshTestID, "DEAD-CODE")
			service.pairingErrorCache.Store(refreshTestID, "unavailable")
			service.pairingRefreshMu.Unlock()
			<-finished

			if code, ok := service.pairingCache.Load(refreshTestID); ok {
				t.Fatalf("code %q outlived its attempt", code)
			}
			if reason, ok := service.pairingErrorCache.Load(refreshTestID); ok {
				t.Fatalf("error %q outlived its attempt", reason)
			}
		})
	}
}

// Teardown paths outside the observer remove its entry, so the observer's own
// cleanup no longer runs: they must drop the refresh and the client it holds.
func TestPairCodeRefreshIsDroppedByEveryTeardown(t *testing.T) {
	pending := func(service *Whatsmiau) bool {
		service.pairingRefreshMu.Lock()
		defer service.pairingRefreshMu.Unlock()
		return service.pairingRefreshes[refreshTestID] != nil
	}
	for name, teardown := range map[string]func(*Whatsmiau){
		"connect method change": func(service *Whatsmiau) {
			service.resetIfConnectMethodChanged(context.Background(), refreshTestID, "")
		},
		"instance runtime state": func(service *Whatsmiau) { service.clearInstanceRuntimeState(refreshTestID) },
	} {
		t.Run(name, func(t *testing.T) {
			service, client, _ := refreshTestService(t)
			service.instanceCache = xsync.NewMap[string, models.Instance]()
			service.startPairingRefresh(refreshTestID, client, true)
			if !pending(service) {
				t.Fatal("setup: no pending refresh")
			}
			teardown(service)
			if pending(service) {
				t.Fatal("the refresh, and the client it references, outlived the attempt")
			}
		})
	}
}
