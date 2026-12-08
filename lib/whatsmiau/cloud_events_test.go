package whatsmiau

import (
	"testing"
	"time"

	"github.com/verbeux-ai/whatsapp-business/listener"
	"github.com/verbeux-ai/whatsmiau/models"
)

func TestEmitCloudTextBuildsMessagesUpsert(t *testing.T) {
	s := &Whatsmiau{emitter: make(chan emitter, 1)}
	instance := &models.Instance{ID: "oficial", Webhook: models.InstanceWebhook{Url: "https://hook.test", Events: []string{"MESSAGES_UPSERT"}}}
	sent := time.Unix(1765200000, 0)

	s.EmitCloudText(instance, &listener.TextMessage{
		ID: "wamid.IN", Message: "olá", Time: sent, ToPhoneNumberId: "p1",
		Contacts: []listener.Contact{{WaID: "5585999999999", Name: "Ana"}},
	})

	select {
	case emitted := <-s.emitter:
		event, ok := emitted.data.(*WookEvent[WookMessageData])
		if !ok || emitted.url != "https://hook.test" {
			t.Fatalf("emitted %T to %q", emitted.data, emitted.url)
		}
		data := event.Data
		if event.Event != WookMessagesUpsert || event.Instance != "oficial" ||
			data.Key.RemoteJid != "5585999999999@s.whatsapp.net" || data.Key.Id != "wamid.IN" || data.Key.FromMe ||
			data.PushName != "Ana" || data.Message.Conversation != "olá" || data.MessageTimestamp != int(sent.Unix()) {
			t.Fatalf("unexpected event: %+v data: %+v", event, data)
		}
	default:
		t.Fatal("no event emitted")
	}
}

func TestEmitCloudTextRespectsWebhookEvents(t *testing.T) {
	s := &Whatsmiau{emitter: make(chan emitter, 1)}
	instance := &models.Instance{ID: "oficial", Webhook: models.InstanceWebhook{Url: "https://hook.test", Events: []string{"CONNECTION_UPDATE"}}}
	s.EmitCloudText(instance, &listener.TextMessage{ID: "wamid.IN", Message: "olá", Time: time.Now()})
	if len(s.emitter) != 0 {
		t.Fatal("messages.upsert must not be emitted when the instance did not subscribe to it")
	}
}
