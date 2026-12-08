package whatsmiau

import (
	"github.com/verbeux-ai/whatsapp-business/listener"
	"github.com/verbeux-ai/whatsmiau/models"
)

// EmitCloudText turns an incoming Cloud API text message into the messages.upsert event the QR provider emits.
func (s *Whatsmiau) EmitCloudText(instance *models.Instance, message *listener.TextMessage) {
	if !enabledWebhookEvents(instance.Webhook)[webhookConfigMessagesUpsert] {
		return
	}

	// shortcut: the sender comes from the change's contacts, fine for 1:1 chats; read "from" once the lib exposes it (WHA-7)
	sender, pushName := "", ""
	if len(message.Contacts) > 0 {
		sender, pushName = message.Contacts[0].WaID, message.Contacts[0].Name
	}

	s.emit(&WookEvent[WookMessageData]{
		Instance: instance.ID,
		DateTime: message.Time,
		Event:    WookMessagesUpsert,
		Data: &WookMessageData{
			Key:              &WookKey{RemoteJid: sender + "@s.whatsapp.net", Id: message.ID},
			PushName:         pushName,
			Message:          &WookMessageRaw{Conversation: message.Message},
			MessageType:      "conversation",
			MessageTimestamp: int(message.Time.Unix()),
			InstanceId:       instance.ID,
		},
	}, instance.Webhook)
}
