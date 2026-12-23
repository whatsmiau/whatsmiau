package whatsmiau

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/verbeux-ai/whatsmiau/models"
)

var (
	testPN  = types.NewJID("5511888888888", types.DefaultUserServer)
	testLID = types.NewJID("123456789012345", types.HiddenUserServer)
)

// mappedLIDStore knows that testPN and testLID are the same user.
type mappedLIDStore struct{ *store.NoopStore }

func (mappedLIDStore) GetLIDForPN(_ context.Context, pn types.JID) (types.JID, error) {
	if pn.ToNonAD() == testPN {
		return testLID, nil
	}
	return types.EmptyJID, nil
}

func (mappedLIDStore) GetPNForLID(_ context.Context, lid types.JID) (types.JID, error) {
	if lid.ToNonAD() == testLID {
		return testPN, nil
	}
	return types.EmptyJID, nil
}

// lidMappedService is a service whose client store maps testPN to testLID.
func lidMappedService(t *testing.T) *Whatsmiau {
	t.Helper()
	ownJID := types.NewJID("5511777777777", types.DefaultUserServer)
	device := &store.Device{ID: &ownJID}
	device.SetAllStores(&store.NoopStore{})
	device.LIDs = mappedLIDStore{&store.NoopStore{}}
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 8)
	service.clients.Store("instance-1", whatsmeow.NewClient(device, nil))
	return service
}

func recoveredFrom(chat, sender types.JID, id types.MessageID, retryCount int, requestID types.MessageID) *events.Message {
	conversation := "hello"
	return (&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: sender, IsGroup: chat.Server == types.GroupServer},
			ID:            id,
			Timestamp:     time.Unix(1764720000, 0),
		},
		RawMessage:           &waE2E.Message{Conversation: &conversation},
		RetryCount:           retryCount,
		UnavailableRequestID: requestID,
	}).UnwrapRaw()
}

// takeEmit returns the next queued webhook delivery, or fails.
func takeEmit(t *testing.T, service *Whatsmiau) emitter {
	t.Helper()
	select {
	case e := <-service.emitter:
		return e
	case <-time.After(time.Second):
		t.Fatal("expected a webhook delivery")
		return emitter{}
	}
}

func noEmit(t *testing.T, service *Whatsmiau, why string) {
	t.Helper()
	select {
	case <-service.emitter:
		t.Fatal(why)
	case <-time.After(50 * time.Millisecond):
	}
}

// Rule (review): a message ID alone is not unique; the same ID in other chats is another message.
func TestRecoveredMessagesWithTheSameIDInDifferentChatsAreBothDelivered(t *testing.T) {
	service := lidMappedService(t)
	instance := upsertInstance()
	eventMap := webhookEventMap(instance.Webhook.Events)
	groupA := types.NewJID("120363000000000001", types.GroupServer)
	groupB := types.NewJID("120363000000000002", types.GroupServer)

	service.handleMessageEvent("instance-1", instance, recoveredFrom(groupA, testPN, "3EB0SAME", 1, ""), eventMap)
	takeEmit(t, service).done(true)
	service.handleMessageEvent("instance-1", instance, recoveredFrom(groupB, testPN, "3EB0SAME", 1, ""), eventMap)
	takeEmit(t, service)
}

// Rule (review): the same ID from another participant of the same group is another message.
func TestRecoveredMessagesWithTheSameIDFromDifferentSendersAreBothDelivered(t *testing.T) {
	service := lidMappedService(t)
	instance := upsertInstance()
	eventMap := webhookEventMap(instance.Webhook.Events)
	group := types.NewJID("120363000000000001", types.GroupServer)
	other := types.NewJID("5511666666666", types.DefaultUserServer)

	service.handleMessageEvent("instance-1", instance, recoveredFrom(group, testPN, "3EB0SAME", 1, ""), eventMap)
	takeEmit(t, service).done(true)
	service.handleMessageEvent("instance-1", instance, recoveredFrom(group, other, "3EB0SAME", 1, ""), eventMap)
	takeEmit(t, service)
}

// Rule: the phone's answer and the sender's resend address the same user by PN and by LID; once the
// store maps them, they are the same message.
func TestRecoveredCopiesAddressedByPNAndLIDAreTheSameMessage(t *testing.T) {
	cases := map[string]struct{ resend, answer *events.Message }{
		"direct chat": {
			recoveredFrom(testLID, testLID, "3EB0DM", 1, ""),
			recoveredFrom(testPN, testPN, "3EB0DM", 0, "REQ-1"),
		},
		"group participant": {
			recoveredFrom(types.NewJID("120363000000000001", types.GroupServer), testLID, "3EB0GROUP", 1, ""),
			recoveredFrom(types.NewJID("120363000000000001", types.GroupServer), testPN, "3EB0GROUP", 0, "REQ-1"),
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			service := lidMappedService(t)
			instance := upsertInstance()
			eventMap := webhookEventMap(instance.Webhook.Events)
			service.handleMessageEvent("instance-1", instance, tc.resend, eventMap)
			takeEmit(t, service).done(true)
			service.handleMessageEvent("instance-1", instance, tc.answer, eventMap)
			noEmit(t, service, "the PN copy was delivered again after the LID copy")
		})
	}
}

// Rule: the same message on another instance is not deduplicated.
func TestRecoveredDedupeIsPerInstance(t *testing.T) {
	service := lidMappedService(t)
	other, _ := service.clients.Load("instance-1")
	service.clients.Store("instance-2", other)
	eventMap := webhookEventMap([]string{"MESSAGES_UPSERT"})
	msg := func() *events.Message { return recoveredFrom(testPN, testPN, "3EB0X", 1, "") }

	service.handleMessageEvent("instance-1", upsertInstance(), msg(), eventMap)
	takeEmit(t, service).done(true)
	second := upsertInstance()
	second.ID = "instance-2"
	service.handleMessageEvent("instance-2", second, msg(), eventMap)
	takeEmit(t, service)
}

// Rule (review): a copy received while no webhook URL is set reached no one, so it does not hide the
// copy that arrives after the URL is configured.
func TestRecoveredCopyWithoutWebhookURLDoesNotHideTheNextCopy(t *testing.T) {
	service := lidMappedService(t)
	noURL := upsertInstance()
	noURL.Webhook.Url = ""
	service.handleMessageEvent("instance-1", noURL, recoveredFrom(testPN, testPN, "3EB0X", 0, "REQ-1"), webhookEventMap(noURL.Webhook.Events))
	noEmit(t, service, "nothing can be sent without a webhook URL")

	withURL := upsertInstance()
	service.handleMessageEvent("instance-1", withURL, recoveredFrom(testPN, testPN, "3EB0X", 1, ""), webhookEventMap(withURL.Webhook.Events))
	takeEmit(t, service)
}

// Rule: a copy whose delivery failed does not hide the next copy.
func TestRecoveredCopyWhoseDeliveryFailedDoesNotHideTheNextCopy(t *testing.T) {
	service := lidMappedService(t)
	instance := upsertInstance()
	eventMap := webhookEventMap(instance.Webhook.Events)

	service.handleMessageEvent("instance-1", instance, recoveredFrom(testPN, testPN, "3EB0X", 0, "REQ-1"), eventMap)
	takeEmit(t, service).done(false)
	service.handleMessageEvent("instance-1", instance, recoveredFrom(testPN, testPN, "3EB0X", 1, ""), eventMap)
	takeEmit(t, service)
}

// Rule: a copy that arrives while another is being delivered waits; it is sent if that delivery fails
// and dropped if it succeeds.
func TestRecoveredCopyArrivingDuringDeliveryWaitsForItsOutcome(t *testing.T) {
	t.Run("delivery fails: the waiting copy is sent", func(t *testing.T) {
		service := lidMappedService(t)
		instance := upsertInstance()
		eventMap := webhookEventMap(instance.Webhook.Events)
		service.handleMessageEvent("instance-1", instance, recoveredFrom(testPN, testPN, "3EB0X", 0, "REQ-1"), eventMap)
		first := takeEmit(t, service)
		service.handleMessageEvent("instance-1", instance, recoveredFrom(testPN, testPN, "3EB0X", 1, ""), eventMap)
		noEmit(t, service, "the second copy was sent while the first was still being delivered")
		first.done(false)
		takeEmit(t, service)
	})
	t.Run("delivery succeeds: the waiting copy is dropped", func(t *testing.T) {
		service := lidMappedService(t)
		instance := upsertInstance()
		eventMap := webhookEventMap(instance.Webhook.Events)
		service.handleMessageEvent("instance-1", instance, recoveredFrom(testPN, testPN, "3EB0X", 0, "REQ-1"), eventMap)
		first := takeEmit(t, service)
		service.handleMessageEvent("instance-1", instance, recoveredFrom(testPN, testPN, "3EB0X", 1, ""), eventMap)
		first.done(true)
		noEmit(t, service, "the waiting copy was sent although the first copy was delivered")
		service.handleMessageEvent("instance-1", instance, recoveredFrom(testPN, testPN, "3EB0X", 2, ""), eventMap)
		noEmit(t, service, "a later copy was sent although the message was delivered")
	})
}

// Rule: the webhook worker reports every outcome exactly once: 2xx is delivered; a client error, a
// refused delivery and a missing URL are not.
func TestWebhookDeliveryReportsItsOutcome(t *testing.T) {
	var status atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(status.Load()))
	}))
	defer server.Close()
	service := &Whatsmiau{webhookClient: server.Client(), emitter: make(chan emitter, 1)}

	outcome := func(e emitter) (bool, int) {
		var mu sync.Mutex
		var calls int
		var delivered bool
		e.done = func(ok bool) { mu.Lock(); calls++; delivered = ok; mu.Unlock() }
		service.processEmit(e)
		mu.Lock()
		defer mu.Unlock()
		return delivered, calls
	}
	payload := map[string]string{"event": "messages.upsert"}

	status.Store(http.StatusOK)
	if delivered, calls := outcome(emitter{url: server.URL, data: payload}); !delivered || calls != 1 {
		t.Fatalf("2xx: delivered=%v calls=%d, want true once", delivered, calls)
	}
	status.Store(http.StatusBadRequest)
	if delivered, calls := outcome(emitter{url: server.URL, data: payload}); delivered || calls != 1 {
		t.Fatalf("4xx: delivered=%v calls=%d, want false once", delivered, calls)
	}
	status.Store(http.StatusOK)
	refused := emitter{url: server.URL, headers: map[string]string{"Authorization": "secret"}, data: payload} // headers over http are refused
	if delivered, calls := outcome(refused); delivered || calls != 1 {
		t.Fatalf("refused delivery: delivered=%v calls=%d, want false once", delivered, calls)
	}

	var missing []bool
	service.emitTracked(payload, models.InstanceWebhook{}, func(ok bool) { missing = append(missing, ok) })
	if len(missing) != 1 || missing[0] {
		t.Fatalf("missing URL reported %v, want [false]", missing)
	}
}

// End to end through the real webhook worker: the first delivery is rejected, so the next copy is sent
// and accepted; after that, further copies are dropped.
func TestRecoveredMessageReachesTheWebhookAfterARejectedDelivery(t *testing.T) {
	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if posts.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	service := lidMappedService(t)
	service.webhookClient = server.Client()
	stop := make(chan struct{})
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			select {
			case e := <-service.emitter:
				service.processEmit(e)
			case <-stop:
				return
			}
		}
	}()
	defer func() { close(stop); workers.Wait() }()

	instance := upsertInstance()
	instance.Webhook.Url = server.URL
	eventMap := webhookEventMap(instance.Webhook.Events)
	waitFor := func(want int32) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for posts.Load() < want && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if got := posts.Load(); got != want {
			t.Fatalf("webhook received %d posts, want %d", got, want)
		}
	}

	service.handleMessageEvent("instance-1", instance, recoveredFrom(testPN, testPN, "3EB0X", 0, "REQ-1"), eventMap)
	service.handleMessageEvent("instance-1", instance, recoveredFrom(testPN, testPN, "3EB0X", 1, ""), eventMap)
	waitFor(2)
	time.Sleep(50 * time.Millisecond) // let the accepted delivery be recorded
	service.handleMessageEvent("instance-1", instance, recoveredFrom(testPN, testPN, "3EB0X", 2, ""), eventMap)
	time.Sleep(100 * time.Millisecond)
	if got := posts.Load(); got != 2 {
		t.Fatalf("webhook received %d posts, want 2 (the copy after the accepted one must be dropped)", got)
	}
}
