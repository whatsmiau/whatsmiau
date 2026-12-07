package whatsmiau

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strconv"
	"time"

	"github.com/go-redis/redis/v8"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
)

const (
	recoveredMessageTTL = 24 * time.Hour
	// How long a copy may hold the lock on its message while it is handled. If its process stops
	// before handling it, the lock expires and a waiting or later copy takes over. Handling a
	// message takes well under this (media downloads time out after 60s).
	recoveredMessageLockLease = 5 * time.Minute
	// How often a copy waiting for another copy of its message checks whether it was handled.
	recoveredMessagePollInterval = time.Second
	// recoveredMessageRedisTimeout bounds each Redis call, some of which run inside the handler
	// whatsmeow calls synchronously.
	recoveredMessageRedisTimeout = 2 * time.Second
	recoveredMessageKeyPrefix    = "recovered:message:"
)

// Each message that failed to decrypt has an entry, "pending" until one of its copies was handled
// and "delivered" afterwards, and while a copy is being handled, a lock that expires on its own.

type recoveredOutcome int

const (
	recoveredCopyHandle    recoveredOutcome = iota // handle the copy (holding the lock, if tracked)
	recoveredCopyDuplicate                         // another copy was delivered: drop this one
	recoveredCopyBusy                              // another copy is being handled: wait for it
)

// KEYS: entry, lock. ARGV: lock token, lease (ms).
// Returns 0 untracked, 1 delivered, 2 locked by another copy, 3 lock acquired.
var claimRecoveredMessage = redis.NewScript(`
local state = redis.call('GET', KEYS[1])
if not state then
	return 0
end
if state == 'delivered' then
	return 1
end
if redis.call('SET', KEYS[2], ARGV[1], 'NX', 'PX', ARGV[2]) then
	return 3
end
return 2
`)

// KEYS: entry, lock. ARGV: lock token, entry TTL (ms).
// Marks the message delivered, unless another copy holds the lock: then that copy is handling it.
// A lock that expired while the copy was handled still counts as its own.
var confirmRecoveredMessage = redis.NewScript(`
local lock = redis.call('GET', KEYS[2])
if lock and lock ~= ARGV[1] then
	return 0
end
if redis.call('GET', KEYS[1]) == 'delivered' then
	return 0
end
local ttl = redis.call('PTTL', KEYS[1])
if ttl <= 0 then
	ttl = tonumber(ARGV[2])
end
redis.call('SET', KEYS[1], 'delivered', 'PX', ttl)
if lock then
	redis.call('DEL', KEYS[2])
end
return 1
`)

// KEYS: lock. ARGV: lock token. Frees the lock if the copy still holds it.
var releaseRecoveredMessage = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
	redis.call('DEL', KEYS[1])
end
return 1
`)

// recoveredMessages makes sure only one copy of a message whatsmeow could not decrypt is
// delivered: the sender's retry and the copy the phone sends back share the message ID. No copy
// is dropped before another one was delivered, and the state is kept in Redis so that it
// survives restarts and is shared by every core process.
type recoveredMessages struct {
	redis        redis.Cmdable
	pollInterval time.Duration
}

// recoveredClaim is the lock a copy holds while it is handled.
type recoveredClaim struct {
	instance string
	id       types.MessageID
	key      string
	lock     string
	token    string
	source   string
}

func newRecoveredMessages(client redis.Cmdable) *recoveredMessages {
	return &recoveredMessages{redis: client, pollInterval: recoveredMessagePollInterval}
}

// recoveredMessageRedisKey is the entry of a message. The braces keep the entry and its lock in
// the same Redis Cluster slot, so the scripts that use both also work on a cluster. Instance names
// are chosen by the account and may contain ':', so the name is prefixed with its length: without
// it, instance "a" with message "false:b" and instance "a:false" with message "b" share a key.
func recoveredMessageRedisKey(instance string, fromMe bool, id types.MessageID) string {
	return recoveredMessageKeyPrefix + "{" + strconv.Itoa(len(instance)) + ":" + instance + ":" +
		strconv.FormatBool(fromMe) + ":" + string(id) + "}"
}

func recoveredMessageLockKey(key string) string {
	return key + ":lock"
}

// expect records a message whatsmeow could not decrypt, so its copies can be told apart.
// It must run synchronously in the whatsmeow event handler: whatsmeow dispatches the
// UndecryptableMessage before either copy, and the core handles events in goroutines.
func (r *recoveredMessages) expect(instance string, info types.MessageInfo) {
	if r == nil || r.redis == nil || info.ID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), recoveredMessageRedisTimeout)
	defer cancel()
	// NX: a message is announced again on every failed retry; keep whether a copy went out.
	key := recoveredMessageRedisKey(instance, info.IsFromMe, info.ID)
	if err := r.redis.SetNX(ctx, key, "pending", recoveredMessageTTL).Err(); err != nil {
		zap.L().Warn("failed to track undecryptable message", zap.String("instance", instance), zap.String("id", string(info.ID)), zap.Error(err))
	}
}

// claim decides what to do with a copy about to be handled. With recoveredCopyHandle, the claim
// is non-nil when the copy holds its message's lock: confirm it once the copy was handled, or
// release it if the copy is not handled.
func (r *recoveredMessages) claim(instance string, evt *events.Message) (*recoveredClaim, recoveredOutcome) {
	c := r.newClaim(instance, evt)
	if c == nil {
		return nil, recoveredCopyHandle
	}
	ctx, cancel := context.WithTimeout(context.Background(), recoveredMessageRedisTimeout)
	defer cancel()
	result, err := claimRecoveredMessage.Run(ctx, r.redis, []string{c.key, c.lock},
		c.token, recoveredMessageLockLease.Milliseconds()).Int()
	if err != nil {
		// Handling a copy twice is better than losing the message.
		zap.L().Warn("failed to claim recovered message", zap.String("instance", instance), zap.String("id", string(c.id)), zap.Error(err))
		return nil, recoveredCopyHandle
	}
	switch result {
	case 1:
		return nil, recoveredCopyDuplicate
	case 2:
		return nil, recoveredCopyBusy
	case 3:
		return c, recoveredCopyHandle
	default:
		return nil, recoveredCopyHandle
	}
}

func (r *recoveredMessages) newClaim(instance string, evt *events.Message) *recoveredClaim {
	if r == nil || r.redis == nil || evt == nil || !isRecoveredCopy(evt) {
		return nil
	}
	id := recoveredMessageID(evt)
	if id == "" {
		return nil
	}
	token := make([]byte, 12)
	_, _ = rand.Read(token)
	key := recoveredMessageRedisKey(instance, evt.Info.IsFromMe, id)
	c := &recoveredClaim{
		instance: instance,
		id:       id,
		key:      key,
		lock:     recoveredMessageLockKey(key),
		token:    hex.EncodeToString(token),
		source:   "sender",
	}
	if evt.UnavailableRequestID != "" {
		c.source = "phone"
	}
	return c
}

// wait blocks until the copy that holds the lock of evt's message settles it, and reports whether
// that copy delivered the message. If it did not (its lock was released or expired), the waiting
// copy must be handled. It gives up waiting, and has the copy handled, once a lease has passed.
func (r *recoveredMessages) wait(instance string, evt *events.Message) (delivered bool) {
	c := r.newClaim(instance, evt)
	if c == nil {
		return false
	}
	deadline := time.Now().Add(recoveredMessageLockLease + recoveredMessageRedisTimeout)
	for time.Now().Before(deadline) {
		time.Sleep(r.pollInterval)
		ctx, cancel := context.WithTimeout(context.Background(), recoveredMessageRedisTimeout)
		values, err := r.redis.MGet(ctx, c.key, c.lock).Result()
		cancel()
		if err != nil {
			// Handling a copy twice is better than losing the message.
			zap.L().Warn("failed to check recovered message", zap.String("instance", instance), zap.String("id", string(c.id)), zap.Error(err))
			return false
		}
		if values[0] == "delivered" {
			return true
		}
		if values[1] == nil {
			return false
		}
	}
	return false
}

// confirm marks the claimed message as delivered once its copy was handled.
func (r *recoveredMessages) confirm(c *recoveredClaim) {
	if r == nil || r.redis == nil || c == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), recoveredMessageRedisTimeout)
	defer cancel()
	confirmed, err := confirmRecoveredMessage.Run(ctx, r.redis, []string{c.key, c.lock},
		c.token, recoveredMessageTTL.Milliseconds()).Int()
	if err != nil {
		zap.L().Warn("failed to confirm recovered message", zap.String("instance", c.instance), zap.String("id", string(c.id)), zap.Error(err))
		return
	}
	if confirmed == 1 {
		logRecoveredMessage(c)
	}
}

// release frees the lock of a copy that was not handled, so a waiting or later copy delivers the
// message.
func (r *recoveredMessages) release(c *recoveredClaim) {
	if r == nil || r.redis == nil || c == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), recoveredMessageRedisTimeout)
	defer cancel()
	if err := releaseRecoveredMessage.Run(ctx, r.redis, []string{c.lock}, c.token).Err(); err != nil {
		zap.L().Warn("failed to release recovered message", zap.String("instance", c.instance), zap.String("id", string(c.id)), zap.Error(err))
	}
}

// logRecoveredMessage counts the messages that failed to decrypt and were recovered. It carries
// only identifiers and the source of the copy: never the content, the chat or the sender, which
// are personal data.
func logRecoveredMessage(c *recoveredClaim) {
	zap.L().Info("recovered undecryptable message",
		zap.String("instance", c.instance),
		zap.String("id", string(c.id)),
		zap.String("source", c.source),
	)
}

// isRecoveredCopy reports whether the message can be a copy of one that failed to decrypt: the
// sender's retry carries its retry count, and the phone's copy the ID of the request it answers.
// Any other message skips Redis.
//
// A stanza that brings the sender key in its own part is dispatched as two messages with the same
// ID: the key alone, then the content. The key alone is never emitted, so it must not claim the
// message, or the content would be dropped as a second copy.
func isRecoveredCopy(evt *events.Message) bool {
	return (evt.RetryCount > 0 || evt.UnavailableRequestID != "") && !isKeyDistributionOnly(evt.Message)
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
