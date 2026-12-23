package whatsmiau

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waWeb"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/models"
	"google.golang.org/protobuf/proto"
)

func undecryptableTestService() *Whatsmiau {
	service := &Whatsmiau{
		clients: xsync.NewMap[string, *whatsmeow.Client](),
		emitter: make(chan emitter, 1),
	}
	service.clients.Store("instance-1", &whatsmeow.Client{})
	return service
}

func undecryptableGroupEvent() *events.UndecryptableMessage {
	return &events.UndecryptableMessage{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:    types.NewJID("120363000000000001", types.GroupServer),
				Sender:  types.NewJID("5511888888888", types.DefaultUserServer),
				IsGroup: true,
			},
			ID:        "3EB0UNREADABLE",
			PushName:  "Member",
			Timestamp: time.Unix(1764720000, 0),
		},
		IsUnavailable:   true,
		DecryptFailMode: events.DecryptFailHide,
	}
}

func TestUndecryptableMessageWebhookIsOptIn(t *testing.T) {
	for _, configuredEvent := range []string{"MESSAGES_UNDECRYPTABLE", "messages.undecryptable"} {
		t.Run(configuredEvent, func(t *testing.T) {
			service := undecryptableTestService()
			instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example/messages", Events: []string{configuredEvent}}}

			service.handleUndecryptableMessageEvent("instance-1", instance, undecryptableGroupEvent(), webhookEventMap(instance.Webhook.Events))

			select {
			case emitted := <-service.emitter:
				payload, ok := emitted.data.(*WookEvent[WookMessageUndecryptableData])
				if !ok {
					t.Fatalf("unexpected emitted data type %T", emitted.data)
				}
				if payload.Event != WookMessagesUndecryptable || payload.Instance != "instance-1" {
					t.Fatalf("unexpected envelope: event=%q instance=%q", payload.Event, payload.Instance)
				}
				key := payload.Data.Key
				if key == nil || key.RemoteJid != "120363000000000001@g.us" || key.Id != "3EB0UNREADABLE" || key.Participant != "5511888888888@s.whatsapp.net" || key.FromMe {
					t.Fatalf("unexpected key: %+v", key)
				}
				if !payload.Data.IsUnavailable || payload.Data.DecryptFailMode != string(events.DecryptFailHide) || payload.Data.MessageTimestamp != 1764720000 || payload.Data.PushName != "Member" || payload.Data.InstanceId != "instance-1" {
					t.Fatalf("unexpected data: %+v", payload.Data)
				}
			case <-time.After(time.Second):
				t.Fatalf("expected undecryptable webhook for configuration %q", configuredEvent)
			}
		})
	}
}

func TestUndecryptableMessageWebhookSkips(t *testing.T) {
	ignoreGroups := true
	status := undecryptableGroupEvent()
	status.Info.Chat = types.StatusBroadcastJID
	cases := map[string]struct {
		instance *models.Instance
		event    *events.UndecryptableMessage
	}{
		"not subscribed": {&models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}, undecryptableGroupEvent()},
		"status":         {&models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UNDECRYPTABLE"}}}, status},
		"groups ignored": {&models.Instance{ID: "instance-1", GroupsIgnore: &ignoreGroups, Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UNDECRYPTABLE"}}}, undecryptableGroupEvent()},
		"nil event":      {&models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UNDECRYPTABLE"}}}, nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			service := undecryptableTestService()
			service.handleUndecryptableMessageEvent("instance-1", tc.instance, tc.event, webhookEventMap(tc.instance.Webhook.Events))
			select {
			case emitted := <-service.emitter:
				t.Fatalf("unexpected webhook: %T", emitted.data)
			default:
			}
		})
	}
}

func TestUndecryptableMessageWebhookIsSentOncePerMessage(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UNDECRYPTABLE"}}}
	eventMap := webhookEventMap(instance.Webhook.Events)

	// whatsmeow raises the event again on each failed retry, from any device of the sender.
	first := undecryptableGroupEvent()
	retry := undecryptableGroupEvent()
	retry.Info.Sender = types.NewADJID("5511888888888", 0, 3)
	otherChat := undecryptableGroupEvent()
	otherChat.Info.Chat = types.NewJID("120363000000000002", types.GroupServer)
	for _, event := range []*events.UndecryptableMessage{first, retry, otherChat} {
		service.handleUndecryptableMessageEvent("instance-1", instance, event, eventMap)
	}
	// The same message on another instance is that instance's own report.
	service.handleUndecryptableMessageEvent("instance-2", &models.Instance{ID: "instance-2", Webhook: instance.Webhook}, undecryptableGroupEvent(), eventMap)

	var chats []string
	for len(service.emitter) > 0 {
		emitted := <-service.emitter
		payload := emitted.data.(*WookEvent[WookMessageUndecryptableData])
		chats = append(chats, payload.Instance+" "+payload.Data.Key.RemoteJid)
	}
	want := []string{"instance-1 120363000000000001@g.us", "instance-1 120363000000000002@g.us", "instance-2 120363000000000001@g.us"}
	if fmt.Sprint(chats) != fmt.Sprint(want) {
		t.Fatalf("webhooks = %v, want %v", chats, want)
	}
}

func TestUndecryptableDedupeExpiresAndStaysBounded(t *testing.T) {
	var d undecryptableDedupe
	now := time.Date(2026, time.December, 7, 12, 0, 0, 0, time.UTC)
	if !d.first("a", now) || d.first("a", now.Add(undecryptableDedupeTTL-time.Second)) {
		t.Fatal("a key is reported once within the TTL")
	}
	if !d.first("a", now.Add(undecryptableDedupeTTL)) {
		t.Fatal("an expired key is reported again")
	}

	var full undecryptableDedupe
	for i := 0; i < undecryptableDedupeMax; i++ {
		full.first(fmt.Sprintf("k%d", i), now.Add(time.Duration(i)*time.Millisecond))
	}
	if !full.first("new", now.Add(time.Minute)) {
		t.Fatal("a new key is accepted when the cache is full")
	}
	if len(full.seen) != undecryptableDedupeMax {
		t.Fatalf("cache size = %d, want %d", len(full.seen), undecryptableDedupeMax)
	}
	if _, kept := full.seen["k0"]; kept {
		t.Fatal("the oldest key is evicted first")
	}
	if full.first("k1", now.Add(time.Minute)) {
		t.Fatal("other keys stay remembered")
	}
}

func TestMessagesUpsertMarksRecoveredMessages(t *testing.T) {
	cases := map[string]struct {
		retryCount  int
		requestID   types.MessageID
		wantPresent bool
	}{
		"first delivery":           {0, "", false},
		"after a retry receipt":    {1, "", true},
		"after a phone re-request": {0, "REQ-1", true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			service := undecryptableTestService()
			instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}
			conversation := "hello"
			event := &events.Message{
				Info:                 undecryptableGroupEvent().Info,
				Message:              &waE2E.Message{Conversation: &conversation},
				RetryCount:           tc.retryCount,
				UnavailableRequestID: tc.requestID,
			}
			service.handleMessageEvent("instance-1", instance, event, webhookEventMap(instance.Webhook.Events))
			select {
			case emitted := <-service.emitter:
				payload := emitted.data.(*WookEvent[WookMessageData])
				wire, err := json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
				var decoded struct {
					Data map[string]any `json:"data"`
				}
				if err := json.Unmarshal(wire, &decoded); err != nil {
					t.Fatal(err)
				}
				recovered, present := decoded.Data["recovered"]
				if present != tc.wantPresent || (present && recovered != true) {
					t.Fatalf("recovered = %v (present %v), want present %v", recovered, present, tc.wantPresent)
				}
			case <-time.After(time.Second):
				t.Fatal("expected messages.upsert")
			}
		})
	}
}

func recoveredTestMessage(retryCount int, requestID types.MessageID) *events.Message {
	conversation := "hello"
	return &events.Message{
		Info:                 undecryptableGroupEvent().Info,
		Message:              &waE2E.Message{Conversation: &conversation},
		RetryCount:           retryCount,
		UnavailableRequestID: requestID,
	}
}

func countUpserts(service *Whatsmiau) int {
	count := 0
	for {
		select {
		case <-service.emitter:
			count++
		case <-time.After(50 * time.Millisecond):
			return count
		}
	}
}

func TestRecoveredMessageIsUpsertedOnce(t *testing.T) {
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}
	cases := map[string][]*events.Message{
		"sender resend, then phone answer": {recoveredTestMessage(1, ""), recoveredTestMessage(0, "REQ-1")},
		"phone answer, then sender resend": {recoveredTestMessage(0, "REQ-1"), recoveredTestMessage(2, "")},
		"two sender resends":               {recoveredTestMessage(1, ""), recoveredTestMessage(2, "")},
	}
	for name, copies := range cases {
		t.Run(name, func(t *testing.T) {
			service := undecryptableTestService()
			service.emitter = make(chan emitter, 4)
			for _, msg := range copies {
				service.handleMessageEvent("instance-1", instance, msg, webhookEventMap(instance.Webhook.Events))
			}
			if got := countUpserts(service); got != 1 {
				t.Fatalf("messages.upsert sent %d times, want 1", got)
			}
		})
	}
}

func TestMessagesNotRecoveredAreNeverDeduplicated(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}
	for range 2 {
		service.handleMessageEvent("instance-1", instance, recoveredTestMessage(0, ""), webhookEventMap(instance.Webhook.Events))
	}
	if got := countUpserts(service); got != 2 {
		t.Fatalf("messages.upsert sent %d times, want 2 (normal delivery must keep its current behavior)", got)
	}
}

func TestRecoveredCopyWithoutContentDoesNotHideTheRealCopy(t *testing.T) {
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}
	emptyAnswer := recoveredTestMessage(0, "REQ-1")
	emptyAnswer.Message = nil
	keyOnlyAnswer := recoveredTestMessage(0, "REQ-2")
	keyOnlyAnswer.Message = &waE2E.Message{SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{GroupID: proto.String("group")}}
	cases := map[string]*events.Message{
		"phone answer without message":        emptyAnswer,
		"phone answer with only a sender key": keyOnlyAnswer,
	}
	for name, contentless := range cases {
		t.Run(name, func(t *testing.T) {
			service := undecryptableTestService()
			service.emitter = make(chan emitter, 4)
			service.handleMessageEvent("instance-1", instance, contentless, webhookEventMap(instance.Webhook.Events))
			service.handleMessageEvent("instance-1", instance, recoveredTestMessage(1, ""), webhookEventMap(instance.Webhook.Events))
			if got := countUpserts(service); got != 1 {
				t.Fatalf("messages.upsert sent %d times, want 1 (the sender's resend must not be dropped)", got)
			}
		})
	}
}

// recoveredEditFromPhone builds an edit answered by the linked phone the way whatsmeow delivers it: the
// phone's WebMessageInfo goes through the real ParseWebMessage, which rewrites Info.ID to the edited
// message's ID and replaces Message with the edited content, keeping the edit only in RawMessage.
func recoveredEditFromPhone(editedID, editID types.MessageID) *events.Message {
	info := undecryptableGroupEvent().Info
	text := "hello, edited"
	return phoneAnswer(&waWeb.WebMessageInfo{
		Key: &waCommon.MessageKey{
			RemoteJID:   proto.String(info.Chat.String()),
			ID:          proto.String(string(editID)),
			Participant: proto.String(info.Sender.String()),
		},
		PushName:         proto.String(info.PushName),
		MessageTimestamp: proto.Uint64(uint64(info.Timestamp.Unix())),
		Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
			Key:           &waCommon.MessageKey{RemoteJID: proto.String(info.Chat.String()), ID: proto.String(string(editedID)), Participant: proto.String(info.Sender.String())},
			EditedMessage: &waE2E.Message{Conversation: &text},
		}},
	}, "REQ-EDIT")
}

// phoneAnswer parses a message answered by the linked phone with whatsmeow's ParseWebMessage and tags it
// with the request ID, as handlePlaceholderResendResponse does.
func phoneAnswer(web *waWeb.WebMessageInfo, requestID types.MessageID) *events.Message {
	evt, err := (&whatsmeow.Client{}).ParseWebMessage(types.EmptyJID, web)
	if err != nil {
		panic(err)
	}
	evt.UnavailableRequestID = requestID
	return evt
}

// A recovered original and its edit answered by the phone are two different webhooks: the original is
// upserted, and the edit goes to messages.edited like an edit that arrived live.
func TestRecoveredEditIsNotMistakenForTheRecoveredOriginal(t *testing.T) {
	cases := map[string]struct {
		events []string
		want   []Wook
	}{
		"only MESSAGES_UPSERT":                {[]string{"MESSAGES_UPSERT"}, []Wook{WookMessagesUpsert}},
		"MESSAGES_UPSERT and MESSAGES_EDITED": {[]string{"MESSAGES_UPSERT", "MESSAGES_EDITED"}, []Wook{WookMessagesUpsert, WookMessagesEdited}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: tc.events}}
			service := undecryptableTestService()
			service.emitter = make(chan emitter, 4)
			original := recoveredTestMessage(1, "")
			service.handleMessageEvent("instance-1", instance, original, webhookEventMap(instance.Webhook.Events))
			service.handleMessageEvent("instance-1", instance, recoveredEditFromPhone(original.Info.ID, "3EB0EDIT"), webhookEventMap(instance.Webhook.Events))
			if got := emittedEvents(service); fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("emitted %v, want %v", got, tc.want)
			}
		})
	}
}

// recoveredEditResend is the sender's resend of an edit: whatsmeow delivers it as a MESSAGE_EDIT protocol
// message under the edit's own ID.
func recoveredEditResend(editedID, editID types.MessageID) *events.Message {
	evt := recoveredTestMessage(1, "")
	evt.Info.ID = editID
	text := "hello, edited"
	evt.Message = &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		Key:           &waCommon.MessageKey{ID: proto.String(string(editedID))},
		EditedMessage: &waE2E.Message{Conversation: &text},
	}}
	return evt
}

func emittedEvents(service *Whatsmiau) []Wook {
	var got []Wook
	for {
		select {
		case emitted := <-service.emitter:
			switch data := emitted.data.(type) {
			case *WookEvent[WookMessageData]:
				got = append(got, data.Event)
			case *WookEvent[WookMessageEditData]:
				got = append(got, data.Event)
			case *WookEvent[WookMessageDeleteData]:
				got = append(got, data.Event)
			default:
				got = append(got, Wook(fmt.Sprintf("%T", data)))
			}
		case <-time.After(50 * time.Millisecond):
			return got
		}
	}
}

func TestRecoveredEditFromPhoneDoesNotHideTheSendersEdit(t *testing.T) {
	cases := map[string]struct {
		events []string
		want   []Wook
	}{
		// The phone's answer and the sender's resend are the same edit: it is sent once.
		"only MESSAGES_EDITED":                {[]string{"MESSAGES_EDITED"}, []Wook{WookMessagesEdited}},
		"MESSAGES_UPSERT and MESSAGES_EDITED": {[]string{"MESSAGES_UPSERT", "MESSAGES_EDITED"}, []Wook{WookMessagesEdited}},
		"only MESSAGES_UPSERT":                {[]string{"MESSAGES_UPSERT"}, nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			service := undecryptableTestService()
			service.emitter = make(chan emitter, 4)
			instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: tc.events}}
			eventMap := webhookEventMap(instance.Webhook.Events)
			// The phone answers first; the sender's resend of the same edit arrives later.
			service.handleMessageEvent("instance-1", instance, recoveredEditFromPhone("3EB0UNREADABLE", "3EB0EDIT"), eventMap)
			service.handleMessageEvent("instance-1", instance, recoveredEditResend("3EB0UNREADABLE", "3EB0EDIT"), eventMap)
			got := emittedEvents(service)
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("emitted %v, want %v", got, tc.want)
			}
		})
	}
}
