package whatsmiau

import (
	"context"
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
	// The tracker runs inside the handler whatsmeow calls synchronously, so a slow Redis must
	// not hold up the connection for long.
	recoveredMessageRedisTimeout = 2 * time.Second
	recoveredMessageKeyPrefix    = "recovered:message:"

	recoveredMessagePending   = "pending"
	recoveredMessageDelivered = "delivered"
)

// Results of deliverRecoveredMessage.
const (
	recoveredCopyDuplicate = 0 // another copy of the message was already handled
	recoveredCopyUntracked = 1 // no failure was recorded for the message: handle it as usual
	recoveredCopyClaimed   = 2 // first copy of a message that failed to decrypt: handle it
)

// deliverRecoveredMessage claims a pending message for the copy being handled.
var deliverRecoveredMessage = redis.NewScript(`
local state = redis.call('GET', KEYS[1])
if state == ARGV[2] then
	return 0
end
if state == ARGV[1] then
	local ttl = redis.call('PTTL', KEYS[1])
	if ttl <= 0 then
		ttl = tonumber(ARGV[3])
	end
	redis.call('SET', KEYS[1], ARGV[2], 'PX', ttl)
	return 2
end
return 1
`)

// releaseRecoveredMessage gives a claim back, keeping the time the entry has left.
var releaseRecoveredMessage = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[2] then
	local ttl = redis.call('PTTL', KEYS[1])
	if ttl <= 0 then
		ttl = tonumber(ARGV[3])
	end
	redis.call('SET', KEYS[1], ARGV[1], 'PX', ttl)
end
return 1
`)

// recoveredMessages makes sure only one copy of a message whatsmeow could not decrypt is handled:
// the sender's retry and the copy the phone sends back share the message ID. The state is kept in
// Redis so that it survives restarts and is shared by every core process.
type recoveredMessages struct {
	redis redis.Cmdable
}

func newRecoveredMessages(client redis.Cmdable) *recoveredMessages {
	return &recoveredMessages{redis: client}
}

func recoveredMessageRedisKey(instance string, fromMe bool, id types.MessageID) string {
	return recoveredMessageKeyPrefix + instance + ":" + strconv.FormatBool(fromMe) + ":" + string(id)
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
	if err := r.redis.SetNX(ctx, key, recoveredMessagePending, recoveredMessageTTL).Err(); err != nil {
		zap.L().Warn("failed to track undecryptable message", zap.String("instance", instance), zap.String("id", string(info.ID)), zap.Error(err))
	}
}

// deliver reports whether the copy must be handled: false only when another copy of the same
// tracked message already was.
func (r *recoveredMessages) deliver(instance string, evt *events.Message) bool {
	if r == nil || r.redis == nil || evt == nil || !isRecoveredCopy(evt) {
		return true
	}
	id := recoveredMessageID(evt)
	if id == "" {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), recoveredMessageRedisTimeout)
	defer cancel()
	key := recoveredMessageRedisKey(instance, evt.Info.IsFromMe, id)
	result, err := deliverRecoveredMessage.Run(ctx, r.redis, []string{key},
		recoveredMessagePending, recoveredMessageDelivered, recoveredMessageTTL.Milliseconds()).Int()
	if err != nil {
		// Handling a copy twice is better than losing the message.
		zap.L().Warn("failed to check recovered message", zap.String("instance", instance), zap.String("id", string(id)), zap.Error(err))
		return true
	}
	if result == recoveredCopyClaimed {
		logRecoveredMessage(instance, id, evt)
	}
	return result != recoveredCopyDuplicate
}

// logRecoveredMessage counts the messages that failed to decrypt and were recovered. It carries
// only identifiers and the source of the copy: never the content, the chat or the sender, which
// are personal data.
func logRecoveredMessage(instance string, id types.MessageID, evt *events.Message) {
	source := "sender"
	if evt.UnavailableRequestID != "" {
		source = "phone"
	}
	zap.L().Info("recovered undecryptable message",
		zap.String("instance", instance),
		zap.String("id", string(id)),
		zap.String("source", source),
	)
}

func (r *recoveredMessages) release(instance string, evt *events.Message) {
	if r == nil || r.redis == nil || evt == nil || !isRecoveredCopy(evt) {
		return
	}
	id := recoveredMessageID(evt)
	if id == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), recoveredMessageRedisTimeout)
	defer cancel()
	key := recoveredMessageRedisKey(instance, evt.Info.IsFromMe, id)
	if err := releaseRecoveredMessage.Run(ctx, r.redis, []string{key},
		recoveredMessagePending, recoveredMessageDelivered, recoveredMessageTTL.Milliseconds()).Err(); err != nil {
		zap.L().Warn("failed to release recovered message", zap.String("instance", instance), zap.String("id", string(id)), zap.Error(err))
	}
}

// isRecoveredCopy reports whether the message can be a copy of one that failed to decrypt: the
// sender's retry carries its retry count, and the phone's copy the ID of the request it answers.
// Any other message skips Redis.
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
