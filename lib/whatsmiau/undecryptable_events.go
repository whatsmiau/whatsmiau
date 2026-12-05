package whatsmiau

import (
	"context"
	"time"

	"github.com/verbeux-ai/whatsmiau/models"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
)

// handleUndecryptableMessageEvent reports a message the device could not read. whatsmeow emits it when a
// ciphertext fails to decrypt, or when the sender sent no ciphertext to this device (IsUnavailable), and then
// asks the sender for a retry; if the retry works, the same message ID later arrives as messages.upsert.
// It is opt-in (MESSAGES_UNDECRYPTABLE): a group admin can use it to notice a message that reached the other
// members but was never readable by the admin's device.
func (s *Whatsmiau) handleUndecryptableMessageEvent(id string, instance *models.Instance, e *events.UndecryptableMessage, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigMessagesUndecryptable] || e == nil {
		return
	}
	if e.Info.Chat == types.StatusBroadcastJID || e.Info.Chat.Server == types.BroadcastServer {
		return
	}
	if canIgnoreGroup(&events.Message{Info: e.Info}, instance) {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	jid, lid := s.GetJidLid(ctx, id, e.Info.Chat)
	senderJid, _ := s.GetJidLid(ctx, id, e.Info.Sender)
	addressingMode := "lid"
	if lid == "" {
		addressingMode = "jid"
	}

	ts := e.Info.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}

	data := &WookMessageUndecryptableData{
		Key: &WookKey{
			RemoteJid:      jid,
			RemoteLid:      lid,
			FromMe:         e.Info.IsFromMe,
			Id:             e.Info.ID,
			Participant:    senderJid,
			AddressingMode: addressingMode,
		},
		PushName:         e.Info.PushName,
		MessageTimestamp: int(ts.Unix()),
		IsUnavailable:    e.IsUnavailable,
		UnavailableType:  string(e.UnavailableType),
		DecryptFailMode:  string(e.DecryptFailMode),
		InstanceId:       instance.ID,
	}

	zap.L().Debug("undecryptable message event", zap.String("instance", id), zap.String("chat", e.Info.Chat.String()), zap.Bool("unavailable", e.IsUnavailable))
	s.emit(&WookEvent[WookMessageUndecryptableData]{
		Instance: instance.ID,
		Data:     data,
		DateTime: ts,
		Event:    WookMessagesUndecryptable,
	}, instance.Webhook)
}
