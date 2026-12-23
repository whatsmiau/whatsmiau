package whatsmiau

import (
	"context"
	"sync"
	"time"

	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

type recoveredDedupe struct {
	mu        sync.Mutex
	delivered undecryptableDedupe
	pending   map[string]*recoveredPending
}

type recoveredPending struct {
	standby func(done func(delivered bool))
}

// wasDelivered reports whether a copy of the message already reached the webhook.
func (d *recoveredDedupe) wasDelivered(key string) bool {
	return d.delivered.has(key, time.Now())
}

// offer hands a complete copy over for delivery. send must deliver it and call done exactly once with
// the outcome, possibly before returning.
func (d *recoveredDedupe) offer(key string, send func(done func(delivered bool))) {
	d.mu.Lock()
	if d.delivered.has(key, time.Now()) {
		d.mu.Unlock()
		return
	}
	if d.pending == nil {
		d.pending = make(map[string]*recoveredPending)
	}
	if pending, inFlight := d.pending[key]; inFlight {
		pending.standby = send
		d.mu.Unlock()
		return
	}
	d.pending[key] = &recoveredPending{}
	d.mu.Unlock()

	var once sync.Once
	send(func(delivered bool) {
		once.Do(func() { d.finish(key, delivered) })
	})
}

func (d *recoveredDedupe) finish(key string, delivered bool) {
	d.mu.Lock()
	pending := d.pending[key]
	delete(d.pending, key)
	if delivered {
		d.delivered.first(key, time.Now())
		d.mu.Unlock()
		return
	}
	var standby func(done func(delivered bool))
	if pending != nil {
		standby = pending.standby
	}
	d.mu.Unlock()
	if standby != nil {
		// finish runs in a webhook worker; sending from it could block on a full queue that only the
		// workers drain, so the standby is sent from its own goroutine.
		go d.offer(key, standby)
	}
}

func (s *Whatsmiau) recoveredDedupeKey(instanceID string, e *events.Message) (string, bool) {
	if !isRecoveredMessage(e) || e.Message == nil || isKeyDistributionOnly(e.Message) {
		return "", false
	}
	if e.Message.GetPollUpdateMessage() != nil {
		return "", false
	}
	if sourceID := e.SourceWebMsg.GetKey().GetID(); sourceID != "" && types.MessageID(sourceID) != e.Info.ID {
		return "", false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sender := "me"
	if !e.Info.IsFromMe {
		sender = s.canonicalUser(ctx, instanceID, e.Info.Sender)
	}
	return instanceID + "|" + s.canonicalUser(ctx, instanceID, e.Info.Chat) + "|" + sender + "|" + string(e.Info.ID), true
}

// canonicalUser returns the LID for a user when the store knows it, and the plain JID otherwise.
func (s *Whatsmiau) canonicalUser(ctx context.Context, instanceID string, jid types.JID) string {
	pn, lid := s.extractJidLid(ctx, instanceID, jid)
	if lid != "" {
		return lid
	}
	return pn
}
