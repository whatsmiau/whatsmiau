package whatsmiau

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types/events"
)

type pairPhoneCall struct {
	phone string
	push  bool
}

// pairingTestService is a service in the middle of a code pairing for id,
// observed with client and showing the code "OLD1-CODE".
func pairingTestService(id string, client *whatsmeow.Client) *Whatsmiau {
	service := &Whatsmiau{
		qrCache:           xsync.NewMap[string, string](),
		pairingCache:      xsync.NewMap[string, string](),
		pairingErrorCache: xsync.NewMap[string, string](),
		observerRunning:   xsync.NewMap[string, *whatsmeow.Client](),
		lockConnection:    xsync.NewMap[string, *sync.Mutex](),
	}
	service.qrCache.Store(id, "qr")
	service.observerRunning.Store(id, client)
	service.pairingCache.Store(id, "OLD1-CODE")
	return service
}

func recordPairPhone(service *Whatsmiau, code string, err error) *[]pairPhoneCall {
	var mu sync.Mutex
	calls := &[]pairPhoneCall{}
	service.pairPhone = func(_ context.Context, _ *whatsmeow.Client, phone string, push bool) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		*calls = append(*calls, pairPhoneCall{phone, push})
		return code, err
	}
	return calls
}

func TestPairCodeRefreshReplacesTheCachedCode(t *testing.T) {
	const id = "instance"
	client := &whatsmeow.Client{}
	service := pairingTestService(id, client)
	service.pairingErrorCache.Store(id, "unavailable")
	calls := recordPairPhone(service, "NEW2-CODE", nil)

	service.refreshPairingCode(context.Background(), id, client, "5511999999999", false)

	if got, _ := service.pairingCache.Load(id); got != "NEW2-CODE" {
		t.Fatalf("cached code = %q, want NEW2-CODE", got)
	}
	if len(*calls) != 1 || (*calls)[0] != (pairPhoneCall{"5511999999999", false}) {
		t.Fatalf("PairPhone calls = %+v, want one without push notification", *calls)
	}
	if got := service.pairingFailure(id); got != "" {
		t.Fatalf("pairingFailure = %q, want empty", got)
	}
	// Connect serves the code through ensurePairingCode.
	if got := service.ensurePairingCode(context.Background(), id, client, "5511999999999"); got != "NEW2-CODE" {
		t.Fatalf("ensurePairingCode = %q, want NEW2-CODE", got)
	}
	if len(*calls) != 1 {
		t.Fatalf("ensurePairingCode requested another code: %+v", *calls)
	}
}

func TestPairCodeRefreshForcedManualOnlyDropsTheCode(t *testing.T) {
	const id = "instance"
	client := &whatsmeow.Client{}
	service := pairingTestService(id, client)
	calls := recordPairPhone(service, "NEW2-CODE", nil)

	service.refreshPairingCode(context.Background(), id, client, "5511999999999", true)

	if _, ok := service.pairingCache.Load(id); ok {
		t.Fatal("forced manual refresh kept the old code")
	}
	if len(*calls) != 0 {
		t.Fatalf("forced manual refresh requested a code: %+v", *calls)
	}

	// The next connect request asks for a code the usual way.
	if got := service.ensurePairingCode(context.Background(), id, client, "5511999999999"); got != "NEW2-CODE" {
		t.Fatalf("ensurePairingCode = %q, want NEW2-CODE", got)
	}
	if len(*calls) != 1 || !(*calls)[0].push {
		t.Fatalf("PairPhone calls = %+v, want one with push notification", *calls)
	}
}

func TestPairCodeRefreshIgnoresAttemptsThatEnded(t *testing.T) {
	const id = "instance"
	client := &whatsmeow.Client{}

	tests := map[string]func(*Whatsmiau){
		"attempt torn down": func(s *Whatsmiau) { s.qrCache.Delete(id) },
		"observer stopped":  func(s *Whatsmiau) { s.observerRunning.Delete(id) },
		"another client":    func(s *Whatsmiau) { s.observerRunning.Store(id, &whatsmeow.Client{}) },
	}
	for name, end := range tests {
		t.Run(name, func(t *testing.T) {
			service := pairingTestService(id, client)
			calls := recordPairPhone(service, "NEW2-CODE", nil)
			end(service)

			service.refreshPairingCode(context.Background(), id, client, "5511999999999", false)

			if got, _ := service.pairingCache.Load(id); got != "OLD1-CODE" {
				t.Fatalf("cached code = %q, want it untouched", got)
			}
			if len(*calls) != 0 {
				t.Fatalf("PairPhone calls = %+v, want none", *calls)
			}
		})
	}
}

func TestPairCodeRefreshDiscardsACodeForAnAttemptThatEndedMeanwhile(t *testing.T) {
	const id = "instance"
	client := &whatsmeow.Client{}
	service := pairingTestService(id, client)
	service.pairPhone = func(context.Context, *whatsmeow.Client, string, bool) (string, error) {
		service.qrCache.Delete(id)
		return "NEW2-CODE", nil
	}

	service.refreshPairingCode(context.Background(), id, client, "5511999999999", false)

	if got, ok := service.pairingCache.Load(id); ok {
		t.Fatalf("cached code = %q, want none", got)
	}
}

func TestPairCodeRefreshFailureIsReported(t *testing.T) {
	const id = "instance"
	client := &whatsmeow.Client{}
	service := pairingTestService(id, client)
	recordPairPhone(service, "", errors.New("server returned error 500"))

	service.refreshPairingCode(context.Background(), id, client, "5511999999999", false)

	if _, ok := service.pairingCache.Load(id); ok {
		t.Fatal("failed refresh kept the old code")
	}
	if got := service.pairingFailure(id); got != "unavailable" {
		t.Fatalf("pairingFailure = %q, want unavailable", got)
	}
}

func TestPairCodeRefreshAndConnectRequestOneCode(t *testing.T) {
	const id = "instance"
	client := &whatsmeow.Client{}
	service := pairingTestService(id, client)

	var calls atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	service.pairPhone = func(context.Context, *whatsmeow.Client, string, bool) (string, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return "NEW2-CODE", nil
	}

	refreshed := make(chan struct{})
	go func() {
		service.refreshPairingCode(context.Background(), id, client, "5511999999999", false)
		close(refreshed)
	}()
	<-entered

	// A connect request while the refresh is in flight waits for its code.
	served := make(chan string, 1)
	go func() { served <- service.ensurePairingCode(context.Background(), id, client, "5511999999999") }()
	select {
	case code := <-served:
		t.Fatalf("connect returned %q before the refresh finished", code)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	<-refreshed

	if got := <-served; got != "NEW2-CODE" {
		t.Fatalf("connect served %q, want NEW2-CODE", got)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("PairPhone called %d times, want 1", n)
	}
}

func TestPairCodeRefreshHandlerOnlyActsOnRefreshEvents(t *testing.T) {
	const id = "instance"
	client := &whatsmeow.Client{}
	service := pairingTestService(id, client)
	requested := make(chan bool, 2)
	service.pairPhone = func(_ context.Context, _ *whatsmeow.Client, _ string, push bool) (string, error) {
		requested <- push
		return "NEW2-CODE", nil
	}
	handler := service.pairCodeRefreshHandler(context.Background(), id, client, "5511999999999")

	handler(&events.QR{Codes: []string{"qr"}})
	handler(&events.PairSuccess{})
	handler(&events.PairCodeRefresh{})

	select {
	case push := <-requested:
		if push {
			t.Fatal("refresh requested a code with push notification")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("refresh event did not request a new code")
	}
	select {
	case <-requested:
		t.Fatal("a non-refresh event requested a code")
	case <-time.After(50 * time.Millisecond):
	}
}
