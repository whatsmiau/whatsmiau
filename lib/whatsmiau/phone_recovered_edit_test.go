package whatsmiau

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waWeb"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"google.golang.org/protobuf/proto"
)

const (
	phoneEditChat   = "5511888888888@s.whatsapp.net"
	phoneEditOrigID = "3EB0ORIGINAL"
	phoneEditID     = "3EB0EDITSTANZA"
)

func phoneEditProtocol(text string) *waE2E.Message {
	return &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		Key:           &waCommon.MessageKey{RemoteJID: proto.String(phoneEditChat), ID: proto.String(phoneEditOrigID)},
		EditedMessage: &waE2E.Message{Conversation: proto.String(text)},
	}}
}

// phoneEditAnswer is the phone's answer for an edit in a direct chat, parsed by whatsmeow's ParseWebMessage.
func phoneEditAnswer(message *waE2E.Message) *events.Message {
	return phoneAnswer(&waWeb.WebMessageInfo{
		Key:              &waCommon.MessageKey{RemoteJID: proto.String(phoneEditChat), ID: proto.String(phoneEditID)},
		PushName:         proto.String("Contact"),
		MessageTimestamp: proto.Uint64(1764720000),
		Message:          message,
	}, "REQ-1")
}

// liveEdit is the same edit as it arrives directly from the sender.
func liveEdit(message *waE2E.Message) *events.Message {
	chat, _ := types.ParseJID(phoneEditChat)
	return (&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: chat},
			ID:            phoneEditID,
			PushName:      "Contact",
			Timestamp:     time.Unix(1764720000, 0),
		},
		RawMessage: message,
	}).UnwrapRaw()
}

func takeEdit(t *testing.T, service *Whatsmiau) *WookMessageEditData {
	t.Helper()
	emitted := takeEmit(t, service)
	data, ok := emitted.data.(*WookEvent[WookMessageEditData])
	if !ok {
		t.Fatalf("expected messages.edited, got %T", emitted.data)
	}
	if emitted.done != nil {
		emitted.done(true)
	}
	return data.Data
}

// whatsmeow's ParseWebMessage rewrites an edit answered by the phone; it must still reach messages.edited
// with the same payload as the edit that arrives live, and never as an empty "unknown" upsert.
func TestPhoneRecoveredEditMatchesTheLiveEdit(t *testing.T) {
	wrappers := map[string]func(*waE2E.Message) *waE2E.Message{
		"protocol message": func(m *waE2E.Message) *waE2E.Message { return m },
		"edited message wrapper": func(m *waE2E.Message) *waE2E.Message {
			return &waE2E.Message{EditedMessage: &waE2E.FutureProofMessage{Message: m}}
		},
		"ephemeral wrapper": func(m *waE2E.Message) *waE2E.Message {
			return &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: m}}
		},
	}
	for name, wrap := range wrappers {
		t.Run(name, func(t *testing.T) {
			instance := upsertInstance("MESSAGES_UPSERT", "MESSAGES_EDITED")
			eventMap := webhookEventMap(instance.Webhook.Events)

			phone := phoneEditAnswer(wrap(phoneEditProtocol("texto editado")))
			if phone.Info.ID != phoneEditOrigID || phone.Message.GetProtocolMessage() != nil {
				t.Fatalf("ParseWebMessage no longer rewrites edits (id=%s); revisit restorePhoneRecoveredEdit", phone.Info.ID)
			}
			service := undecryptableTestService()
			service.emitter = make(chan emitter, 4)
			service.handleMessageEvent("instance-1", instance, phone, eventMap)
			got := takeEdit(t, service)
			noEmit(t, service, "the phone's edit must not also be sent as an upsert")

			liveService := undecryptableTestService()
			liveService.emitter = make(chan emitter, 4)
			liveService.handleMessageEvent("instance-1", instance, liveEdit(wrap(phoneEditProtocol("texto editado"))), eventMap)
			want := takeEdit(t, liveService)

			if got.Key.Id != phoneEditOrigID || got.MessageType != "conversation" || got.EditedMessage.Conversation != "texto editado" {
				t.Fatalf("unexpected edit payload: key=%+v type=%q message=%+v", got.Key, got.MessageType, got.EditedMessage)
			}
			gotJSON, _ := json.Marshal(got)
			wantJSON, _ := json.Marshal(want)
			if string(gotJSON) != string(wantJSON) {
				t.Fatalf("phone edit payload differs from the live edit:\n got  %s\n want %s", gotJSON, wantJSON)
			}
		})
	}
}

// Subscribers of messages.upsert only get nothing for a phone-recovered edit, as for a live edit.
func TestPhoneRecoveredEditWithoutEditSubscription(t *testing.T) {
	instance := upsertInstance("MESSAGES_UPSERT")
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	service.handleMessageEvent("instance-1", instance, phoneEditAnswer(phoneEditProtocol("texto editado")), webhookEventMap(instance.Webhook.Events))
	noEmit(t, service, "an edit must not be sent as messages.upsert")
}

// Our own edit answered by the phone keeps fromMe and the sent status.
func TestPhoneRecoveredOwnEdit(t *testing.T) {
	instance := upsertInstance("MESSAGES_EDITED")
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	evt := phoneAnswer(&waWeb.WebMessageInfo{
		Key:                             &waCommon.MessageKey{RemoteJID: proto.String(phoneEditChat), ID: proto.String(phoneEditID), FromMe: proto.Bool(true)},
		OriginalSelfAuthorUserJIDString: proto.String("5511777777777@s.whatsapp.net"),
		MessageTimestamp:                proto.Uint64(1764720000),
		Message:                         phoneEditProtocol("meu texto editado"),
	}, "REQ-2")
	service.handleMessageEvent("instance-1", instance, evt, webhookEventMap(instance.Webhook.Events))
	got := takeEdit(t, service)
	if got.Status != "sent" || got.EditedMessage.Conversation != "meu texto editado" || got.Key.Id != phoneEditOrigID {
		t.Fatalf("unexpected own edit payload: %+v", got)
	}
}

// A message answered by the phone that is not an edit is still upserted under its own ID.
func TestPhoneRecoveredMessageIsStillUpserted(t *testing.T) {
	instance := upsertInstance("MESSAGES_UPSERT", "MESSAGES_EDITED")
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	evt := phoneAnswer(&waWeb.WebMessageInfo{
		Key:              &waCommon.MessageKey{RemoteJID: proto.String(phoneEditChat), ID: proto.String(phoneEditOrigID)},
		MessageTimestamp: proto.Uint64(1764720000),
		Message:          &waE2E.Message{Conversation: proto.String("oi")},
	}, "REQ-3")
	service.handleMessageEvent("instance-1", instance, evt, webhookEventMap(instance.Webhook.Events))
	got := emittedMessages(service)
	if len(got) != 1 || got[0].Key.Id != phoneEditOrigID || got[0].MessageType != "conversation" || !got[0].Recovered {
		t.Fatalf("unexpected upserts: %+v", got)
	}
}

// The event whatsmeow dispatched is not changed: the restored edit is a copy.
func TestRestorePhoneRecoveredEditDoesNotMutateTheEvent(t *testing.T) {
	evt := phoneEditAnswer(phoneEditProtocol("texto editado"))
	restored := restorePhoneRecoveredEdit(evt)
	if restored == evt {
		t.Fatal("expected a copy")
	}
	if evt.Info.ID != phoneEditOrigID || evt.Message.GetConversation() != "texto editado" {
		t.Fatalf("original event changed: id=%s message=%v", evt.Info.ID, evt.Message)
	}
	if restored.Info.ID != phoneEditID || restored.Message.GetProtocolMessage().GetType() != waE2E.ProtocolMessage_MESSAGE_EDIT {
		t.Fatalf("edit not restored: id=%s message=%v", restored.Info.ID, restored.Message)
	}
	live := liveEdit(phoneEditProtocol("texto editado"))
	if restorePhoneRecoveredEdit(live) != live {
		t.Fatal("a live edit must be left alone")
	}
}

// If the webhook does not accept the phone's edit, the sender's resend of the same edit is still sent.
func TestRecoveredEditIsResentWhenTheWebhookFails(t *testing.T) {
	instance := upsertInstance("MESSAGES_EDITED")
	eventMap := webhookEventMap(instance.Webhook.Events)
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)

	service.handleMessageEvent("instance-1", instance, phoneEditAnswer(phoneEditProtocol("texto editado")), eventMap)
	first := takeEmit(t, service)
	if first.done == nil {
		t.Fatal("a recovered edit must be tracked until the webhook accepts it")
	}
	first.done(false)

	resend := liveEdit(phoneEditProtocol("texto editado"))
	resend.RetryCount = 1
	service.handleMessageEvent("instance-1", instance, resend, eventMap)
	takeEdit(t, service)

	// Once delivered, a later copy of the same edit is dropped.
	again := liveEdit(phoneEditProtocol("texto editado"))
	again.RetryCount = 2
	service.handleMessageEvent("instance-1", instance, again, eventMap)
	noEmit(t, service, "a delivered recovered edit must not be sent again")
}

// Edits that were not recovered are never deduplicated.
func TestLiveEditsAreNotDeduplicated(t *testing.T) {
	instance := upsertInstance("MESSAGES_EDITED")
	eventMap := webhookEventMap(instance.Webhook.Events)
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	service.handleMessageEvent("instance-1", instance, liveEdit(phoneEditProtocol("a")), eventMap)
	service.handleMessageEvent("instance-1", instance, liveEdit(phoneEditProtocol("a")), eventMap)
	takeEdit(t, service)
	takeEdit(t, service)
}
