package whatsmiau

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/puzpuzpuz/xsync/v4"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/proto"

	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/models"
)

var testRecoveredChat = types.NewJID("5511999999999", types.DefaultUserServer)

// testRedis starts a Redis server for one test; every tracker built on it shares its state, as
// the core processes share the production Redis.
func testRedis(t *testing.T) *miniredis.Miniredis {
	t.Helper()
	return miniredis.RunT(t)
}

// trackerOn is the tracker of one core process using the given Redis.
func trackerOn(t *testing.T, server *miniredis.Miniredis) *recoveredMessages {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return newRecoveredMessages(client)
}

func newTestRecoveredMessages(t *testing.T) *recoveredMessages {
	t.Helper()
	return trackerOn(t, testRedis(t))
}

// fromSender is the copy whatsmeow emits when the sender's retry decrypts: the retry stanza
// carries its retry count.
func fromSender(id string, msg *waE2E.Message) *events.Message {
	evt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: testRecoveredChat, Sender: testRecoveredChat},
			ID:            id,
			PushName:      "Maria",
			Timestamp:     testStatusAt,
			StanzaTag:     "message",
		},
		RawMessage: msg,
		RetryCount: 1,
	}
	return evt.UnwrapRaw()
}

// fromPhone is the copy whatsmeow emits when the phone answers its request for the message,
// built with the same parser whatsmeow uses.
func fromPhone(t *testing.T, chat types.JID, participant, id string, msg *waE2E.Message) *events.Message {
	t.Helper()
	webMsg := &waWeb.WebMessageInfo{
		Key:              &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), FromMe: proto.Bool(false), ID: proto.String(id)},
		MessageTimestamp: proto.Uint64(uint64(testStatusAt.Unix())),
		PushName:         proto.String("Maria"),
		Message:          msg,
	}
	if participant != "" {
		webMsg.Participant = proto.String(participant)
	}
	evt, err := (&whatsmeow.Client{}).ParseWebMessage(types.EmptyJID, webMsg)
	if err != nil {
		t.Fatalf("ParseWebMessage: %v", err)
	}
	evt.UnavailableRequestID = "REQ-" + id
	return evt
}

func undecryptable(id string) *events.UndecryptableMessage {
	return &events.UndecryptableMessage{Info: types.MessageInfo{
		MessageSource: types.MessageSource{Chat: testRecoveredChat, Sender: testRecoveredChat},
		ID:            id,
	}}
}

func text(s string) *waE2E.Message { return &waE2E.Message{Conversation: proto.String(s)} }

func TestRecoveredMessagesPassesMessagesThatNeverFailed(t *testing.T) {
	r := newTestRecoveredMessages(t)
	for i := 0; i < 3; i++ {
		if !r.deliver("inst", fromSender("M1", text("oi"))) {
			t.Fatalf("copy %d of an untracked message was dropped", i+1)
		}
	}
}

// A message that was neither retried nor sent back by the phone cannot be a recovered copy, so
// the handler must not wait on Redis for it.
func TestRecoveredMessagesSkipsRedisForRegularMessages(t *testing.T) {
	server := testRedis(t)
	r := trackerOn(t, server)
	regular := fromSender("M1", text("oi"))
	regular.RetryCount = 0

	before := server.CommandCount()
	for i := 0; i < 3; i++ {
		if !r.deliver("inst", regular) {
			t.Fatalf("regular message %d was dropped", i+1)
		}
	}
	r.release("inst", regular)
	if got := server.CommandCount() - before; got != 0 {
		t.Fatalf("regular messages sent %d commands to Redis, want 0", got)
	}
}

func TestRecoveredMessagesHandlesOnlyTheFirstCopy(t *testing.T) {
	for _, tt := range []struct {
		name          string
		first, second func(t *testing.T) *events.Message
	}{
		{"sender retry first",
			func(*testing.T) *events.Message { return fromSender("M1", text("oi")) },
			func(t *testing.T) *events.Message { return fromPhone(t, testRecoveredChat, "", "M1", text("oi")) }},
		{"phone first",
			func(t *testing.T) *events.Message { return fromPhone(t, testRecoveredChat, "", "M1", text("oi")) },
			func(*testing.T) *events.Message { return fromSender("M1", text("oi")) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newTestRecoveredMessages(t)
			r.expect("inst", undecryptable("M1").Info)
			if !r.deliver("inst", tt.first(t)) {
				t.Fatal("first copy was dropped")
			}
			// Every failed retry announces the message again; that must not reopen it.
			r.expect("inst", undecryptable("M1").Info)
			if r.deliver("inst", tt.second(t)) {
				t.Fatal("second copy was handled")
			}
		})
	}
}

// A retry that brings the sender key in its own part is dispatched as the key alone and then the
// content, with the same ID. The key alone is filtered before the webhook, so it must not take the
// content's place.
func TestRecoveredMessagesKeyDistributionDoesNotClaim(t *testing.T) {
	r := newTestRecoveredMessages(t)
	r.expect("inst", undecryptable("M1").Info)

	keyOnly := fromSender("M1", &waE2E.Message{SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{
		GroupID:                             proto.String("120363000000000001@g.us"),
		AxolotlSenderKeyDistributionMessage: []byte{1},
	}})
	if !isKeyDistributionOnly(keyOnly.Message) {
		t.Fatal("fixture is not a key-distribution-only message")
	}
	if !r.deliver("inst", keyOnly) {
		t.Fatal("key distribution was dropped")
	}
	if !r.deliver("inst", fromSender("M1", text("oi"))) {
		t.Fatal("content was dropped after its sender key")
	}
	if r.deliver("inst", fromPhone(t, testRecoveredChat, "", "M1", text("oi"))) {
		t.Fatal("phone copy was handled after the content")
	}
}

// Each recovered message is logged once, at info, so recoveries can be counted. The entry must
// carry only identifiers and the source: no content, chat, sender or push name.
func TestRecoveredMessagesLogsRecoveryWithoutPersonalData(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	t.Cleanup(zap.ReplaceGlobals(zap.New(core)))

	r := newTestRecoveredMessages(t)
	group := types.NewJID("120363000000000001", types.GroupServer)
	r.expect("inst", undecryptable("M1").Info)
	r.expect("inst", undecryptable("M2").Info)

	phone := fromPhone(t, group, testStatusViewer.String(), "M1", text("segredo"))
	r.deliver("inst", phone)
	r.deliver("inst", fromSender("M1", text("segredo"))) // duplicate: no new entry
	r.deliver("inst", fromSender("M2", text("segredo")))
	r.deliver("inst", fromSender("M3", text("segredo"))) // never failed: no entry

	entries := logs.FilterMessage("recovered undecryptable message").AllUntimed()
	want := []map[string]any{
		{"instance": "inst", "id": "M1", "source": "phone"},
		{"instance": "inst", "id": "M2", "source": "sender"},
	}
	if len(entries) != len(want) {
		t.Fatalf("got %d recovery logs, want %d: %v", len(entries), len(want), entries)
	}
	for i, entry := range entries {
		if entry.Level != zap.InfoLevel {
			t.Errorf("entry %d level = %v, want info", i, entry.Level)
		}
		if got := entry.ContextMap(); !reflect.DeepEqual(got, want[i]) {
			t.Errorf("entry %d fields = %v, want exactly %v", i, got, want[i])
		}
	}
	for _, entry := range logs.AllUntimed() {
		line := fmt.Sprint(entry.Message, entry.ContextMap())
		for _, personal := range []string{"segredo", "Maria", group.User, testStatusViewer.User, testRecoveredChat.User} {
			if strings.Contains(line, personal) {
				t.Errorf("log %q leaks %q", line, personal)
			}
		}
	}
}

func TestRecoveredMessagesKeysByInstanceAndDirection(t *testing.T) {
	r := newTestRecoveredMessages(t)
	r.expect("inst", undecryptable("M1").Info)
	r.deliver("inst", fromSender("M1", text("oi")))

	if !r.deliver("other", fromSender("M1", text("oi"))) {
		t.Error("a message of another instance was dropped")
	}
	own := fromSender("M1", text("oi"))
	own.Info.IsFromMe = true
	if !r.deliver("inst", own) {
		t.Error("an own message with the same ID was dropped")
	}
}

func TestRecoveredMessagesForgetsAfterTTL(t *testing.T) {
	server := testRedis(t)
	r := trackerOn(t, server)
	r.expect("inst", undecryptable("M1").Info)
	r.deliver("inst", fromSender("M1", text("oi")))

	key := recoveredMessageRedisKey("inst", false, "M1")
	if ttl := server.TTL(key); ttl <= 0 || ttl > recoveredMessageTTL {
		t.Fatalf("TTL after delivery = %v, want up to %v", ttl, recoveredMessageTTL)
	}
	server.FastForward(recoveredMessageTTL)
	if server.Exists(key) {
		t.Fatal("entry did not expire")
	}
	if !r.deliver("inst", fromPhone(t, testRecoveredChat, "", "M1", text("oi"))) {
		t.Error("a copy arriving after the TTL was dropped")
	}
}

// Every failed retry announces the message again; that must not extend how long it is kept.
func TestRecoveredMessagesRepeatedFailureKeepsTTL(t *testing.T) {
	server := testRedis(t)
	r := trackerOn(t, server)
	r.expect("inst", undecryptable("M1").Info)
	server.FastForward(recoveredMessageTTL - time.Hour)
	r.expect("inst", undecryptable("M1").Info)
	if ttl := server.TTL(recoveredMessageRedisKey("inst", false, "M1")); ttl > time.Hour {
		t.Fatalf("TTL = %v after a repeated failure, want at most 1h", ttl)
	}
}

// The core restarts on every deploy, and the phone's copy can arrive hours after the sender's:
// the copy handled before the restart must still drop the one that arrives after it.
func TestRecoveredMessagesSurviveRestart(t *testing.T) {
	server := testRedis(t)
	before := trackerOn(t, server)
	before.expect("inst", undecryptable("M1").Info)
	if !before.deliver("inst", fromSender("M1", text("oi"))) {
		t.Fatal("first copy was dropped")
	}

	after := trackerOn(t, server)
	if after.deliver("inst", fromPhone(t, testRecoveredChat, "", "M1", text("oi"))) {
		t.Fatal("second copy was handled after a restart")
	}
}

// A failure announced before a restart still pairs the copies that arrive after it.
func TestRecoveredMessagesExpectSurvivesRestart(t *testing.T) {
	server := testRedis(t)
	trackerOn(t, server).expect("inst", undecryptable("M1").Info)

	after := trackerOn(t, server)
	if !after.deliver("inst", fromPhone(t, testRecoveredChat, "", "M1", text("oi"))) {
		t.Fatal("first copy was dropped")
	}
	if after.deliver("inst", fromSender("M1", text("oi"))) {
		t.Fatal("second copy was handled")
	}
}

// Copies handled at the same time by different core processes claim the message only once.
func TestRecoveredMessagesConcurrentCopiesAcrossProcesses(t *testing.T) {
	server := testRedis(t)
	trackerOn(t, server).expect("inst", undecryptable("M1").Info)

	const copies = 20
	trackers := make([]*recoveredMessages, copies)
	for i := range trackers {
		trackers[i] = trackerOn(t, server)
	}
	var handled atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < copies; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := fromSender("M1", text("oi"))
			if i%2 == 0 {
				c = fromPhone(t, testRecoveredChat, "", "M1", text("oi"))
			}
			if trackers[i].deliver("inst", c) {
				handled.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if got := handled.Load(); got != 1 {
		t.Fatalf("%d copies were handled, want 1", got)
	}
}

// A claim given back by one process can be taken by a copy in another.
func TestRecoveredMessagesReleaseAcrossProcesses(t *testing.T) {
	server := testRedis(t)
	first, second := trackerOn(t, server), trackerOn(t, server)
	first.expect("inst", undecryptable("M1").Info)
	phone := fromPhone(t, testRecoveredChat, "", "M1", text("oi"))
	if !first.deliver("inst", phone) {
		t.Fatal("first copy was dropped")
	}
	first.release("inst", phone)
	if !second.deliver("inst", fromSender("M1", text("oi"))) {
		t.Fatal("copy after release was dropped")
	}
	if second.deliver("inst", fromSender("M1", text("oi"))) {
		t.Fatal("third copy was handled")
	}
}

// Without Redis the message is handled: a duplicate is better than a lost message.
func TestRecoveredMessagesRedisDownHandlesTheMessage(t *testing.T) {
	server := testRedis(t)
	r := trackerOn(t, server)
	r.expect("inst", undecryptable("M1").Info)
	r.deliver("inst", fromSender("M1", text("oi")))
	server.Close()

	start := time.Now()
	r.expect("inst", undecryptable("M2").Info)
	if !r.deliver("inst", fromPhone(t, testRecoveredChat, "", "M1", text("oi"))) {
		t.Fatal("copy was dropped while Redis was down")
	}
	r.release("inst", fromSender("M1", text("oi")))
	if elapsed := time.Since(start); elapsed > 3*recoveredMessageRedisTimeout {
		t.Fatalf("calls with Redis down took %v", elapsed)
	}
}

// The phone sends an edit back with Info.ID set to the edited message; the failure was announced
// with the ID of the edit stanza.
func TestRecoveredMessagesMatchesEditsByStanzaID(t *testing.T) {
	edit := &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		Key:           &waCommon.MessageKey{RemoteJID: proto.String(testRecoveredChat.String()), ID: proto.String("ORIGINAL")},
		EditedMessage: text("corrigido"),
	}}
	phone := fromPhone(t, testRecoveredChat, "", "EDIT1", edit)
	if phone.Info.ID != "ORIGINAL" {
		t.Fatalf("whatsmeow kept Info.ID = %q; this test expects it to point at the edited message", phone.Info.ID)
	}

	r := newTestRecoveredMessages(t)
	r.expect("inst", undecryptable("EDIT1").Info)
	if !r.deliver("inst", fromSender("EDIT1", edit)) {
		t.Fatal("first copy of the edit was dropped")
	}
	if r.deliver("inst", phone) {
		t.Fatal("second copy of the edit was handled")
	}
}

func TestRecoveredMessagesNilIsInert(t *testing.T) {
	for name, r := range map[string]*recoveredMessages{"nil tracker": nil, "nil redis": newRecoveredMessages(nil)} {
		r.expect("inst", undecryptable("M1").Info)
		if !r.deliver("inst", fromSender("M1", text("oi"))) || !r.deliver("inst", fromSender("M1", text("oi"))) {
			t.Errorf("%s dropped a message", name)
		}
		r.release("inst", fromSender("M1", text("oi")))
	}
}

func TestNormalizeRecoveredMessageRestoresStatusFrames(t *testing.T) {
	group := types.NewJID("120363000000000001", types.GroupServer)
	participant := testStatusViewer.String()
	for _, tt := range []struct {
		name          string
		evt           *events.Message
		isStatusFrame bool
	}{
		{"personal status", fromPhone(t, types.StatusBroadcastJID, participant, "S1", text("bom dia")), true},
		{"group status", fromPhone(t, group, participant, "S2", &waE2E.Message{GroupStatusMessage: &waE2E.FutureProofMessage{Message: text("bom dia")}}), true},
		{"group status v2", fromPhone(t, group, participant, "S3", &waE2E.Message{GroupStatusMessageV2: &waE2E.FutureProofMessage{Message: text("bom dia")}}), true},
		{"direct message", fromPhone(t, testRecoveredChat, "", "M1", text("oi")), false},
		{"group message", fromPhone(t, group, participant, "M2", text("oi")), false},
	} {
		normalizeRecoveredMessage(tt.evt)
		if got := isNonNewsletterStatusFrame(tt.evt); got != tt.isStatusFrame {
			t.Errorf("%s: isNonNewsletterStatusFrame = %t, want %t", tt.name, got, tt.isStatusFrame)
		}
	}

	decrypted := fromSender("M3", text("oi"))
	decrypted.Info.StanzaTag = "status"
	normalizeRecoveredMessage(decrypted)
	if decrypted.Info.StanzaTag != "status" {
		t.Errorf("normalize changed the stanza tag of a decrypted message to %q", decrypted.Info.StanzaTag)
	}
}

// Without the stanza tag, a group status the phone sent back reached the webhook as a group message.
func TestRecoveredGroupStatusIsNotEmitted(t *testing.T) {
	s, instance, collect := statusEventsHarness(t, "MESSAGES_UPSERT")
	group := types.NewJID("120363000000000001", types.GroupServer)
	evt := fromPhone(t, group, testStatusViewer.String(), "S2", &waE2E.Message{GroupStatusMessage: &waE2E.FutureProofMessage{Message: text("bom dia")}})
	s.handleMessageEvent("inst", instance, evt, enabledWebhookEvents(instance.Webhook))
	if got := collect(); len(got) != 0 {
		t.Fatalf("recovered group status reached the webhook: %v", got)
	}
}

// A message the phone sends back must reach the webhook exactly as if it had decrypted.
func TestRecoveredMessageWebhookMatchesDecryptedMessage(t *testing.T) {
	s, instance, collect := statusEventsHarness(t, "MESSAGES_UPSERT")
	s.handleMessageEvent("inst", instance, fromSender("M1", text("oi")), enabledWebhookEvents(instance.Webhook))
	s.handleMessageEvent("inst", instance, fromPhone(t, testRecoveredChat, "", "M1", text("oi")), enabledWebhookEvents(instance.Webhook))

	got := collect()
	if len(got) != 2 {
		t.Fatalf("got %d webhooks, want 2: %v", len(got), got)
	}
	if !reflect.DeepEqual(got[0], got[1]) {
		t.Errorf("webhooks differ:\ndecrypted: %v\nfrom phone: %v", got[0], got[1])
	}
}

// The handler whatsmeow calls must drop the second copy no matter which one it dispatches first.
func TestEventHandlerEmitsRecoveredMessageOnce(t *testing.T) {
	enabled := true
	instance := models.Instance{ID: "inst", Webhook: models.InstanceWebhook{Enabled: &enabled, Url: "http://webhook.test", Events: []string{"MESSAGES_UPSERT"}}}
	s := &Whatsmiau{
		clients:           xsync.NewMap[string, *whatsmeow.Client](),
		instanceCache:     xsync.NewMap[string, models.Instance](),
		emitter:           make(chan emitter, 10),
		handlerSemaphore:  make(chan struct{}, 10),
		recoveredMessages: newTestRecoveredMessages(t),
	}
	s.clients.Store("inst", &whatsmeow.Client{})
	s.instanceCache.Store("inst", instance)
	handle := s.Handle("inst")

	handle(undecryptable("M1"))
	handle(fromPhone(t, testRecoveredChat, "", "M1", text("oi")))
	handle(fromSender("M1", text("oi")))
	handle(fromSender("M2", text("outra")))

	var ids []string
	timeout := time.After(2 * time.Second)
	for len(ids) < 2 {
		select {
		case e := <-s.emitter:
			ids = append(ids, e.data.(*WookEvent[WookMessageData]).Data.Key.Id)
		case <-timeout:
			t.Fatalf("got webhooks %v, want M1 and M2", ids)
		}
	}
	select {
	case e := <-s.emitter:
		t.Fatalf("unexpected extra webhook for %s (already got %v)", e.data.(*WookEvent[WookMessageData]).Data.Key.Id, ids)
	case <-time.After(200 * time.Millisecond):
	}
}

// recoveredTestRepo answers List with the instances it holds; empty means not found.
type recoveredTestRepo struct{ instances []models.Instance }

func (r *recoveredTestRepo) Create(context.Context, *models.Instance) error { return nil }
func (r *recoveredTestRepo) List(context.Context, string) ([]models.Instance, error) {
	return r.instances, nil
}
func (r *recoveredTestRepo) Update(_ context.Context, _ string, i *models.Instance) (*models.Instance, error) {
	return i, nil
}
func (r *recoveredTestRepo) Delete(context.Context, string) error { return nil }

func recoveredHandlerHarness(t *testing.T) (*Whatsmiau, models.Instance) {
	enabled := true
	instance := models.Instance{ID: "inst", Webhook: models.InstanceWebhook{Enabled: &enabled, Url: "http://webhook.test", Events: []string{"MESSAGES_UPSERT"}}}
	s := &Whatsmiau{
		clients:           xsync.NewMap[string, *whatsmeow.Client](),
		instanceCache:     xsync.NewMap[string, models.Instance](),
		repo:              &recoveredTestRepo{},
		emitter:           make(chan emitter, 10),
		handlerSemaphore:  make(chan struct{}, 10),
		recoveredMessages: newTestRecoveredMessages(t),
	}
	return s, instance
}

// waitHandlers waits until every handler goroutine has returned.
func waitHandlers(s *Whatsmiau) {
	for i := 0; i < cap(s.handlerSemaphore); i++ {
		s.handlerSemaphore <- struct{}{}
	}
	for i := 0; i < cap(s.handlerSemaphore); i++ {
		<-s.handlerSemaphore
	}
}

func emittedIDs(s *Whatsmiau) []string {
	var ids []string
	for {
		select {
		case e := <-s.emitter:
			ids = append(ids, e.data.(*WookEvent[WookMessageData]).Data.Key.Id)
		default:
			return ids
		}
	}
}

// A copy from a client that was replaced is discarded by the handler; it must not keep the
// current client's copy from reaching the webhook.
func TestRecoveredMessageFromReplacedClientDoesNotClaimIt(t *testing.T) {
	s, instance := recoveredHandlerHarness(t)
	s.instanceCache.Store("inst", instance)
	stale, current := &whatsmeow.Client{}, &whatsmeow.Client{}
	s.clients.Store("inst", current)

	s.handleClient("inst", current)(undecryptable("M1"))
	s.handleClient("inst", stale)(fromPhone(t, testRecoveredChat, "", "M1", text("oi")))
	s.handleClient("inst", current)(fromSender("M1", text("oi")))
	waitHandlers(s)

	if ids := emittedIDs(s); !reflect.DeepEqual(ids, []string{"M1"}) {
		t.Fatalf("webhooks = %v, want M1 once", ids)
	}
}

// A copy discarded because the instance could not be loaded gives its claim back, so the
// next copy still delivers the message.
func TestRecoveredMessageDiscardedCopyIsReleased(t *testing.T) {
	s, instance := recoveredHandlerHarness(t)
	s.clients.Store("inst", &whatsmeow.Client{})
	handle := s.Handle("inst")

	handle(undecryptable("M1"))
	handle(fromPhone(t, testRecoveredChat, "", "M1", text("oi")))
	waitHandlers(s)
	if ids := emittedIDs(s); len(ids) != 0 {
		t.Fatalf("webhooks = %v without an instance, want none", ids)
	}

	s.instanceCache.Store("inst", instance)
	handle(fromSender("M1", text("oi")))
	handle(fromPhone(t, testRecoveredChat, "", "M1", text("oi")))
	waitHandlers(s)
	if ids := emittedIDs(s); !reflect.DeepEqual(ids, []string{"M1"}) {
		t.Fatalf("webhooks = %v, want M1 once", ids)
	}
}

// Every client the core creates goes through newWhatsmeowClient, which must apply
// RECOVER_MESSAGES_FROM_PHONE.
func TestNewWhatsmeowClientFollowsRecoverMessagesFromPhone(t *testing.T) {
	previous := env.Env.RecoverMessagesFromPhone
	t.Cleanup(func() { env.Env.RecoverMessagesFromPhone = previous })

	for _, enabled := range []bool{true, false} {
		env.Env.RecoverMessagesFromPhone = enabled
		device, _ := recoveryDevice("5511999999000")
		if got := newWhatsmeowClient(device, nil).AutomaticMessageRerequestFromPhone; got != enabled {
			t.Errorf("RecoverMessagesFromPhone=%t: AutomaticMessageRerequestFromPhone = %t", enabled, got)
		}
	}
}
