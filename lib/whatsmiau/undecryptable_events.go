package whatsmiau

import (
	"context"
	"sync"
	"time"

	"github.com/verbeux-ai/whatsmiau/models"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
)

// handleUndecryptableMessageEvent reports a message the device could not read. whatsmeow emits it when a
// ciphertext fails to decrypt, or when the sender sent no ciphertext to this device (IsUnavailable), and then
// asks the sender for a retry; if the retry works, the same message ID later arrives as messages.upsert.
// It is opt-in (MESSAGES_UNDECRYPTABLE) and sent once per message (instance + chat + ID): a group admin can use it to notice a message that reached the other
// members but was never readable by the admin's device.
func (s *Whatsmiau) handleUndecryptableMessageEvent(id string, instance *models.Instance, e *events.UndecryptableMessage, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigMessagesUndecryptable] || e == nil {
		return
	}
	if e.Info.Chat == types.StatusBroadcastJID || e.Info.Chat.Server == types.BroadcastServer {
		return
	}
	if canIgnoreGroup(&events.Message{Info: e.Info}, instance) || outsideGroupsOnly(instance, e.Info.Chat) {
		return
	}
	// One webhook per message: whatsmeow raises the event again on each failed retry.
	if !s.undecryptableSeen.first(undecryptableKey(id, e.Info), time.Now()) {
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

const (
	// whatsmeow retries a failed decryption a few times within minutes, and an offline device can get the
	// same ciphertext again after reconnecting; an hour covers both without growing the cache.
	undecryptableDedupeTTL = time.Hour
	// Upper bound on remembered message keys across all instances; the oldest goes first when it is full.
	undecryptableDedupeMax = 10000
)

// undecryptableDedupe remembers which messages were already reported as undecryptable, so each one is
// sent once per instance+chat+ID. In memory only: a restart may report a message once more.
type undecryptableDedupe struct {
	mu   sync.Mutex
	seen map[string]time.Time // key -> expiry
	ttl  time.Duration        // undecryptableDedupeTTL when zero
}

// has reports whether key was recorded and has not expired, without recording it.
func (d *undecryptableDedupe) has(key string, now time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	expiry, ok := d.seen[key]
	return ok && now.Before(expiry)
}

// first records key and reports whether it was not seen (or had expired).
func (d *undecryptableDedupe) first(key string, now time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.seen == nil {
		d.seen = make(map[string]time.Time)
	}
	if expiry, ok := d.seen[key]; ok && now.Before(expiry) {
		return false
	}
	if len(d.seen) >= undecryptableDedupeMax {
		for k, expiry := range d.seen {
			if !now.Before(expiry) {
				delete(d.seen, k)
			}
		}
		for len(d.seen) >= undecryptableDedupeMax {
			oldestKey, oldest := "", time.Time{}
			for k, expiry := range d.seen {
				if oldestKey == "" || expiry.Before(oldest) {
					oldestKey, oldest = k, expiry
				}
			}
			delete(d.seen, oldestKey)
		}
	}
	ttl := d.ttl
	if ttl == 0 {
		ttl = undecryptableDedupeTTL
	}
	d.seen[key] = now.Add(ttl)
	return true
}

func undecryptableKey(instanceID string, info types.MessageInfo) string {
	return instanceID + "|" + info.Chat.ToNonAD().String() + "|" + string(info.ID)
}

func (s *Whatsmiau) missingRequestedMedia(instance *models.Instance, m *waE2E.Message, raw *WookMessageRaw) bool {
	if m == nil || raw == nil {
		return false
	}
	if m.GetImageMessage() == nil && m.GetAudioMessage() == nil && m.GetDocumentMessage() == nil &&
		m.GetVideoMessage() == nil && m.GetStickerMessage() == nil && m.GetPtvMessage() == nil {
		return false
	}
	wantBase64 := instance.Webhook.Base64 != nil && *instance.Webhook.Base64
	wantURL := s.fileStorage != nil && shouldSaveMedia(instance)
	return (wantBase64 && raw.Base64 == "") || (wantURL && raw.MediaURL == "")
}

// isRecoveredMessage tells a message that only arrived after this device asked for it again.
func isRecoveredMessage(e *events.Message) bool {
	return e != nil && (e.RetryCount > 0 || e.UnavailableRequestID != "")
}
