package whatsmiau

import (
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/models"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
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
