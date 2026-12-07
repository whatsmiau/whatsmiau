package whatsmiau

import (
	"sync"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

const (
	recoveredMessageTTL        = 24 * time.Hour
	recoveredMessageLimit      = 100_000
	recoveredMessagePruneEvery = time.Minute
)

type recoveredMessageKey struct {
	instance string
	fromMe   bool
	id       types.MessageID
}

type recoveredMessageEntry struct {
	delivered bool
	expires   time.Time
}

type recoveredMessages struct {
	mu        sync.Mutex
	entries   map[recoveredMessageKey]recoveredMessageEntry
	nextPrune time.Time
	now       func() time.Time
}

func newRecoveredMessages() *recoveredMessages {
	return &recoveredMessages{
		entries: make(map[recoveredMessageKey]recoveredMessageEntry),
		now:     time.Now,
	}
}

// expect records a message whatsmeow could not decrypt, so its copies can be told apart.
// It must run synchronously in the whatsmeow event handler: whatsmeow dispatches the
// UndecryptableMessage before either copy, and the core handles events in goroutines.
func (r *recoveredMessages) expect(instance string, info types.MessageInfo) {
	if r == nil || info.ID == "" {
		return
	}
	key := recoveredMessageKey{instance: instance, fromMe: info.IsFromMe, id: info.ID}

	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	r.pruneLocked(now, false)
	if entry, ok := r.entries[key]; ok && now.Before(entry.expires) {
		// A message is announced again on every failed retry; keep whether a copy went out.
		return
	}
	if len(r.entries) >= recoveredMessageLimit {
		r.pruneLocked(now, true)
		if len(r.entries) >= recoveredMessageLimit {
			return
		}
	}
	r.entries[key] = recoveredMessageEntry{expires: now.Add(recoveredMessageTTL)}
}

func (r *recoveredMessages) deliver(instance string, evt *events.Message) bool {
	if r == nil || evt == nil {
		return true
	}
	key := recoveredMessageKey{instance: instance, fromMe: evt.Info.IsFromMe, id: recoveredMessageID(evt)}
	if key.id == "" {
		return true
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[key]
	if !ok || !r.now().Before(entry.expires) {
		return true
	}
	if entry.delivered {
		return false
	}
	entry.delivered = true
	r.entries[key] = entry
	return true
}

func (r *recoveredMessages) release(instance string, evt *events.Message) {
	if r == nil || evt == nil {
		return
	}
	key := recoveredMessageKey{instance: instance, fromMe: evt.Info.IsFromMe, id: recoveredMessageID(evt)}

	r.mu.Lock()
	defer r.mu.Unlock()
	if entry, ok := r.entries[key]; ok && entry.delivered {
		entry.delivered = false
		r.entries[key] = entry
	}
}

func (r *recoveredMessages) pruneLocked(now time.Time, force bool) {
	if !force && now.Before(r.nextPrune) {
		return
	}
	r.nextPrune = now.Add(recoveredMessagePruneEvery)
	for key, entry := range r.entries {
		if !now.Before(entry.expires) {
			delete(r.entries, key)
		}
	}
}

func recoveredMessageID(evt *events.Message) types.MessageID {
	if evt.UnavailableRequestID != "" {
		if id := evt.SourceWebMsg.GetKey().GetID(); id != "" {
			return id
		}
	}
	return evt.Info.ID
}

func normalizeRecoveredMessage(evt *events.Message) {
	if evt == nil || evt.UnavailableRequestID == "" || evt.Info.StanzaTag != "" {
		return
	}
	if evt.Info.Chat == types.StatusBroadcastJID || isGroupStatusContent(evt.RawMessage) || isGroupStatusContent(evt.Message) {
		evt.Info.StanzaTag = "status"
		return
	}
	evt.Info.StanzaTag = "message"
}

func isGroupStatusContent(msg *waE2E.Message) bool {
	return msg.GetGroupStatusMessage().GetMessage() != nil || msg.GetGroupStatusMessageV2().GetMessage() != nil
}
