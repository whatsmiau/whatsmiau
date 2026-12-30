package whatsmiau

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/models"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/proto"
)

var testGroup = types.NewJID("120363000000000001", types.GroupServer)

// groupsOnlyService returns a function that runs an event through Handle and
// lists the webhooks it produced.
func groupsOnlyService(t *testing.T, groupsOnly *bool, groupsAllow ...string) func(any) []string {
	t.Helper()
	s := lidMappedService(t)
	s.instanceCache = xsync.NewMap[string, models.Instance]()
	s.handlerSemaphore = make(chan struct{}, 1)
	enabled := true
	s.instanceCache.Store("instance-1", models.Instance{
		ID: "instance-1", GroupsOnly: groupsOnly, GroupsAllow: groupsAllow, SyncFullHistory: true, RemoteJID: "5511777777777@s.whatsapp.net",
		Webhook: models.InstanceWebhook{Enabled: &enabled, Url: "https://webhook.example", Events: []string{
			"MESSAGES_UPSERT", "MESSAGES_UPDATE", "MESSAGES_DELETE", "MESSAGES_EDITED", "MESSAGES_SET", "MESSAGES_UNDECRYPTABLE",
			"CONTACTS_UPSERT", "GROUP_PARTICIPANTS_UPDATE", "CONNECTION_UPDATE", "CALL",
		}},
	})
	handle := s.Handle("instance-1")
	return func(evt any) []string {
		handle(evt)
		s.handlerSemaphore <- struct{}{} // the handler finished
		<-s.handlerSemaphore
		var sent []string
		for len(s.emitter) > 0 {
			raw, err := json.Marshal((<-s.emitter).data)
			if err != nil {
				t.Fatal(err)
			}
			sent = append(sent, string(raw))
		}
		return sent
	}
}

func messageIn(chat types.JID, msg *waE2E.Message) *events.Message {
	return &events.Message{Message: msg, RawMessage: msg, Info: types.MessageInfo{
		MessageSource: types.MessageSource{Chat: chat, Sender: testPN, IsGroup: chat.Server == types.GroupServer},
		ID:            "MSG", Timestamp: time.Unix(1764720000, 0),
	}}
}

func TestGroupsOnlyFiltersEveryChatEvent(t *testing.T) {
	on, off := true, false
	key := func(chat types.JID) *waCommon.MessageKey {
		return &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), ID: proto.String("OLD")}
	}
	perChat := map[string]func(types.JID) any{
		"message": func(c types.JID) any { return messageIn(c, &waE2E.Message{Conversation: proto.String("hi")}) },
		"delete": func(c types.JID) any {
			return messageIn(c, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: key(c)}})
		},
		"edit": func(c types.JID) any {
			return messageIn(c, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: key(c), EditedMessage: &waE2E.Message{Conversation: proto.String("new")}}})
		},
		"receipt": func(c types.JID) any {
			return &events.Receipt{MessageSource: types.MessageSource{Chat: c, Sender: testPN}, MessageIDs: []types.MessageID{"MSG"}, Type: types.ReceiptTypeRead, Timestamp: time.Now()}
		},
		"undecryptable": func(c types.JID) any {
			return &events.UndecryptableMessage{Info: messageIn(c, nil).Info}
		},
		"call": func(c types.JID) any {
			meta := types.BasicCallMeta{From: testPN, CallID: "CALL-" + c.Server, Timestamp: time.Now()}
			if c.Server == types.GroupServer {
				meta.GroupJID = c
			}
			return &events.CallOffer{BasicCallMeta: meta}
		},
	}
	for name, event := range perChat {
		for option, value := range map[string]*bool{"unset": nil, "off": &off, "on": &on} {
			t.Run(name+"/"+option, func(t *testing.T) {
				send := groupsOnlyService(t, value)
				if got := send(event(testGroup)); len(got) != 1 {
					t.Errorf("group: sent %v, want one webhook", got)
				}
				want := 1
				if value == &on {
					want = 0
				}
				for _, private := range []types.JID{testPN, testLID} {
					if got := send(event(private)); len(got) != want {
						t.Errorf("%s: sent %v, want %d", private, got, want)
					}
				}
			})
		}
	}
}

func TestGroupsOnlyContactsGroupsAndConnection(t *testing.T) {
	on := true
	name := "Group"
	for _, tc := range []struct {
		name    string
		event   any
		wantOff int
		wantOn  int
	}{
		{"contact", &events.PushName{JID: testPN, NewPushName: "Ana"}, 1, 0},
		{"saved contact", &events.Contact{JID: testPN, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana")}}, 1, 0},
		{"business name", &events.BusinessName{JID: testPN, NewBusinessName: "Shop"}, 1, 0},
		{"group name", &events.GroupInfo{JID: testGroup, Name: &types.GroupName{Name: name}}, 1, 1},
		{"participants", &events.GroupInfo{JID: testGroup, Join: []types.JID{testPN}}, 1, 1},
		{"joined group", &events.JoinedGroup{GroupInfo: types.GroupInfo{JID: testGroup}}, 1, 1},
		{"connected", &events.Connected{}, 1, 1},
		{"disconnected", &events.Disconnected{}, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := groupsOnlyService(t, nil)(tc.event); len(got) != tc.wantOff {
				t.Errorf("off: sent %v, want %d", got, tc.wantOff)
			}
			if got := groupsOnlyService(t, &on)(tc.event); len(got) != tc.wantOn {
				t.Errorf("on: sent %v, want %d", got, tc.wantOn)
			}
		})
	}
}

// Offline no picture is sent either way, so the lookup itself is observed.
func TestGroupsOnlySkipsContactPictureLookup(t *testing.T) {
	on := true
	for _, tc := range []struct {
		jid    types.JID
		option *bool
		want   int
	}{{testPN, nil, 1}, {testPN, &on, 0}, {testGroup, &on, 1}} {
		t.Run(fmt.Sprint(tc.jid.Server, tc.option != nil), func(t *testing.T) {
			core, logs := observer.New(zapcore.WarnLevel)
			defer zap.ReplaceGlobals(zap.New(core))()
			groupsOnlyService(t, tc.option)(&events.Picture{JID: tc.jid})
			if got := logs.FilterMessageSnippet("skipping getPic").Len(); got != tc.want {
				t.Fatalf("%d lookups, want %d", got, tc.want)
			}
		})
	}
}

func TestGroupsOnlySkipsChannels(t *testing.T) {
	on := true
	s := lidMappedService(t)
	instance := &models.Instance{ID: "instance-1", GroupsOnly: &on}
	// Without the filter this would reach Redis, which does not exist here.
	s.handleNewsletterLiveUpdate("instance-1", instance, &events.NewsletterLiveUpdate{JID: testNewsletterJID, Messages: []*types.NewsletterMessage{{MessageServerID: 1, ResponsesCount: 1}}}, map[webhookConfigEvent]bool{webhookConfigMessagesUpsert: true})
	if len(s.emitter) != 0 {
		t.Fatal("channel update was sent")
	}
	if got := groupsOnlyService(t, &on)(messageIn(testNewsletterJID, &waE2E.Message{Conversation: proto.String("hi")})); len(got) != 0 {
		t.Fatalf("channel message was sent: %v", got)
	}
}

func TestGroupsOnlyFiltersHistoryByConversation(t *testing.T) {
	on := true
	conversation := func(chat types.JID) *waHistorySync.Conversation {
		return &waHistorySync.Conversation{ID: proto.String(chat.String()), Name: proto.String("chat " + chat.User), Messages: []*waHistorySync.HistorySyncMsg{{Message: &waWeb.WebMessageInfo{
			Key:     &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), ID: proto.String("H")},
			Message: &waE2E.Message{Conversation: proto.String("old")},
		}}}}
	}
	batch := func(progress uint32, chats ...types.JID) *events.HistorySync {
		data := &waHistorySync.HistorySync{
			SyncType: waHistorySync.HistorySync_RECENT.Enum(), Progress: proto.Uint32(progress),
			Pushnames: []*waHistorySync.Pushname{{ID: proto.String(testPN.String()), Pushname: proto.String("Ana")}},
		}
		for _, chat := range chats {
			data.Conversations = append(data.Conversations, conversation(chat))
		}
		return &events.HistorySync{Data: data}
	}
	history := func(chats ...types.JID) *events.HistorySync { return batch(100, chats...) }

	if got := groupsOnlyService(t, nil)(history(testPN, testGroup)); len(got) != 2 || !strings.Contains(strings.Join(got, ""), testPN.User) {
		t.Fatalf("off: private history must be sent: %v", got)
	}
	got := groupsOnlyService(t, &on)(history(testPN, testLID, testGroup))
	if len(got) != 2 { // messages.set and contacts.upsert
		t.Fatalf("on: sent %v, want 2", got)
	}
	for _, payload := range got {
		if !strings.Contains(payload, testGroup.String()) || strings.Contains(payload, testPN.User) || strings.Contains(payload, testLID.User) {
			t.Errorf("on: unexpected chats in %s", payload)
		}
	}
	// The last batch has only private chats: the end is announced without them.
	send := groupsOnlyService(t, &on)
	if got := send(batch(50, testGroup)); len(got) != 2 || !strings.Contains(got[0], `"isLatest":false`) {
		t.Fatalf("on: first batch sent %v", got)
	}
	if got := send(batch(70, testPN)); len(got) != 0 {
		t.Fatalf("on: a private batch before the last sent %v", got)
	}
	got = send(batch(100, testPN))
	if len(got) != 1 || !strings.Contains(got[0], `"data":[]`) || !strings.Contains(got[0], `"isLatest":true`) || !strings.Contains(got[0], `"progress":100`) {
		t.Fatalf("on: last batch sent %v, want an empty final messages.set", got)
	}
	// A batch that never had chats is not sent, as without the option.
	for _, option := range []*bool{nil, &on} {
		if got := strings.Join(groupsOnlyService(t, option)(history()), ""); strings.Contains(got, "messages.set") {
			t.Fatalf("sent %s", got)
		}
	}
}

// Later signals may not carry the group. They are marked with the option off too:
// with MCP history it is the manager that filters, and it only sees the payload.
func TestLaterSignalsOfGroupCallAreMarked(t *testing.T) {
	on := true
	meta := func(id string) types.BasicCallMeta {
		return types.BasicCallMeta{From: testPN, CallID: id, Timestamp: time.Now()}
	}
	withGroup := meta("OFFER")
	withGroup.GroupJID = testGroup
	for _, option := range []*bool{nil, &on} {
		send := groupsOnlyService(t, option)
		for i, step := range []struct {
			event any
			group bool
		}{
			{&events.CallOfferNotice{BasicCallMeta: meta("NOTICE"), Type: "group"}, true},
			{&events.CallRelayLatency{BasicCallMeta: meta("NOTICE")}, true},
			{&events.CallTerminate{BasicCallMeta: meta("NOTICE")}, true},
			{&events.CallOffer{BasicCallMeta: withGroup}, true},
			{&events.CallTerminate{BasicCallMeta: meta("OFFER")}, true},
			{&events.CallOffer{BasicCallMeta: meta("DIRECT")}, false},
			{&events.CallTerminate{BasicCallMeta: meta("DIRECT")}, false},
		} {
			got := send(step.event)
			want := 1
			if option != nil && !step.group {
				want = 0
			}
			if len(got) != want {
				t.Fatalf("on=%v step %d: sent %v, want %d", option != nil, i, got, want)
			}
			if want == 1 && strings.Contains(got[0], `"isGroup":true`) != step.group {
				t.Fatalf("on=%v step %d: isGroup should be %v: %s", option != nil, i, step.group, got[0])
			}
		}
	}
}

// Each event runs in its own goroutine, so the signal may be handled before the
// offer that came first.
func TestGroupCallSignalHandledBeforeItsOffer(t *testing.T) {
	s := lidMappedService(t)
	s.instanceCache = xsync.NewMap[string, models.Instance]()
	s.instanceCache.Store("instance-1", models.Instance{ID: "instance-1"})
	s.handlerSemaphore = make(chan struct{}, 2)
	meta := types.BasicCallMeta{From: testPN, CallID: "C", GroupJID: testGroup}
	s.Handle("instance-1")(&events.CallOffer{BasicCallMeta: meta})
	// The webhook is off, so only the synchronous step can have recorded it.
	data := &WookCallData{CallID: "C"}
	if known := s.resolveCallOrigin("instance-1", data); !known || !data.IsGroup {
		t.Fatal("the group call was not recorded when the offer arrived")
	}
	if s.resolveCallOrigin("instance-2", &WookCallData{CallID: "C"}) {
		t.Fatal("the call leaked to another instance")
	}
}

// CALL is turned on during the call, and its end does not carry the group.
func TestAnySignalWithTheGroupIdentifiesTheCall(t *testing.T) {
	on := true
	with := types.BasicCallMeta{From: testPN, CallID: "C", GroupJID: testGroup}
	for _, first := range []any{
		&events.CallOffer{BasicCallMeta: with}, &events.CallOfferNotice{BasicCallMeta: with}, &events.CallPreAccept{BasicCallMeta: with},
		&events.CallAccept{BasicCallMeta: with}, &events.CallTransport{BasicCallMeta: with}, &events.CallRelayLatency{BasicCallMeta: with},
		&events.CallReject{BasicCallMeta: with}, &events.CallTerminate{BasicCallMeta: with},
	} {
		t.Run(fmt.Sprintf("%T", first), func(t *testing.T) {
			s := lidMappedService(t)
			s.instanceCache = xsync.NewMap[string, models.Instance]()
			s.handlerSemaphore = make(chan struct{}, 1)
			handle := func(evt any, webhookEvent string) {
				s.instanceCache.Store("instance-1", models.Instance{ID: "instance-1", GroupsOnly: &on, Webhook: models.InstanceWebhook{
					Enabled: &on, Url: "https://webhook.example", Events: []string{webhookEvent},
				}})
				s.Handle("instance-1")(evt)
				s.handlerSemaphore <- struct{}{} // the handler finished
				<-s.handlerSemaphore
			}
			handle(first, "MESSAGES_UPSERT")
			handle(&events.CallTerminate{BasicCallMeta: types.BasicCallMeta{From: testPN, CallID: "C"}}, "CALL")
			if len(s.emitter) != 1 {
				t.Fatalf("%d webhooks, want the end of the call", len(s.emitter))
			}
			if raw, _ := json.Marshal((<-s.emitter).data); !strings.Contains(string(raw), `"isGroup":true`) {
				t.Fatalf("sent %s", raw)
			}
		})
	}
}

func TestCallsWithoutIDAreNotMixed(t *testing.T) {
	on := true
	withGroup := types.BasicCallMeta{From: testPN, GroupJID: testGroup}
	other := types.BasicCallMeta{From: types.NewJID("5511888888888", types.DefaultUserServer)}
	for _, option := range []*bool{nil, &on} {
		send := groupsOnlyService(t, option)
		for _, group := range []any{
			&events.CallOfferNotice{BasicCallMeta: types.BasicCallMeta{From: testPN}, Type: "group"},
			&events.CallOffer{BasicCallMeta: withGroup},
		} {
			if got := send(group); len(got) != 1 || !strings.Contains(got[0], `"isGroup":true`) {
				t.Fatalf("on=%v: group call sent %v", option != nil, got)
			}
			got := send(&events.CallOffer{BasicCallMeta: other})
			if option != nil && len(got) != 0 {
				t.Fatalf("on: direct call was sent: %v", got)
			}
			if option == nil && (len(got) != 1 || strings.Contains(got[0], `"isGroup":true`)) {
				t.Fatalf("off: direct call sent %v", got)
			}
		}
	}
}

func TestCallOriginIsRememberedForALongCall(t *testing.T) {
	var calls callOrigins
	now := time.Now()
	calls.remember("C", callGroup, now)
	_, before := calls.get("C", now.Add(callOriginTTL-time.Second))
	_, after := calls.get("C", now.Add(callOriginTTL))
	if !before || after {
		t.Fatal("the call must be remembered for callOriginTTL")
	}
}

// The filter only silences the webhook: automatic call rejection still runs.
func TestGroupsOnlyStillRejectsDirectCalls(t *testing.T) {
	on := true
	core, logs := observer.New(zapcore.ErrorLevel)
	defer zap.ReplaceGlobals(zap.New(core))()
	s := lidMappedService(t)
	instance := &models.Instance{ID: "instance-1", GroupsOnly: &on, RejectCall: &on}
	s.handleCallOfferEvent("instance-1", instance, &events.CallOffer{BasicCallMeta: types.BasicCallMeta{From: testPN, CallID: "C"}}, map[webhookConfigEvent]bool{webhookConfigCall: true})
	// Offline, the attempt to reject is what fails.
	if len(s.emitter) != 0 || logs.FilterMessage("failed to reject call").Len() != 1 {
		t.Fatalf("webhooks=%d logs=%v", len(s.emitter), logs.All())
	}
}
