package whatsmiau

import (
	"context"
	"strings"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/verbeux-ai/whatsmiau/models"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
)

const (
	callOriginTTL          = 24 * time.Hour
	callOriginRedisTimeout = 2 * time.Second

	callPrivate = "private"
	callGroup   = "group"  // a group call whose group is not known yet
	callGroups  = "groups" // signals of the same call named different groups
)

// callOrigins remembers where each recent call comes from, because not every signal says it. Redis
// has a copy, so that a call in progress is still recognized after a restart. Both forget a call
// callOriginTTL after the last signal that said its origin.
type callOrigins struct {
	expiringCache[callOrigin]
	rdb *redis.Client // nil keeps the origins only in memory
}

type callOrigin struct {
	name    string // callPrivate, callGroup, callGroups or the JID of the group
	saved   string // the name in Redis
	checked bool   // Redis was read, so nothing said before a restart is missing
}

func callOriginKey(id, callID string) string {
	return "call_origin:" + id + ":" + callID
}

func callOriginRank(origin string) int {
	switch origin {
	case "":
		return 0
	case callPrivate:
		return 1
	case callGroup:
		return 2
	}
	return 3 // the JID of a group, or callGroups
}

// mostSpecificOrigin does not depend on the order, so the memory and Redis choose the same one.
func mostSpecificOrigin(origins ...string) (best string) {
	for _, origin := range origins {
		if rank, bestRank := callOriginRank(origin), callOriginRank(best); rank > bestRank {
			best = origin
		} else if rank == bestRank && origin != best {
			best = callGroups
		}
	}
	return best
}

// remember records what a signal says. It only touches the memory: find shares it with Redis.
func (c *callOrigins) remember(key, origin string, now time.Time) {
	c.update(key, now, callOriginTTL, func(entry *expiringEntry[callOrigin]) {
		entry.value.name, entry.value.saved = mostSpecificOrigin(entry.value.name, origin), ""
		entry.expiry = now.Add(callOriginTTL)
	})
}

// find returns the most specific origin known, empty when there is none. Until the memory and Redis
// agree, it saves what the memory has and reads what was saved, since a signal received after a
// restart may say less than the ones before it. checked is false when Redis could not be read, and the
// call may then belong to a group even if the origin is callPrivate.
func (c *callOrigins) find(key string, now time.Time) (origin string, checked bool) {
	entry, known := c.get(key, now)
	current := entry.value
	if c.rdb == nil || known && current.saved == current.name {
		return current.name, true
	}
	ctx, cancel := context.WithTimeout(context.Background(), callOriginRedisTimeout)
	defer cancel()
	var names *redis.StringSliceCmd
	var ttl *redis.DurationCmd
	if _, err := c.rdb.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		if known {
			// A set keeps every origin, so the order of the writes does not matter.
			pipe.SAdd(ctx, key, current.name)
			pipe.PExpire(ctx, key, entry.expiry.Sub(now))
		}
		names, ttl = pipe.SMembers(ctx, key), pipe.PTTL(ctx, key)
		return nil
	}); err != nil {
		zap.L().Warn("failed to share call origin with redis", zap.Error(err))
		return current.name, current.checked
	}
	saved := mostSpecificOrigin(names.Val()...)
	if saved == "" {
		return current.name, true
	}
	// Another signal may have arrived meanwhile.
	c.update(key, now, ttl.Val(), func(entry *expiringEntry[callOrigin]) {
		origin = mostSpecificOrigin(entry.value.name, saved)
		entry.value = callOrigin{name: origin, saved: saved, checked: true}
	})
	return origin, true
}

// rememberCallOrigin runs in the order the signals arrive. It returns the function that shares the
// origin with Redis, or nil when the signal does not say it.
func (s *Whatsmiau) rememberCallOrigin(id string, evt any) (save func()) {
	var meta types.BasicCallMeta
	origin := ""
	switch e := evt.(type) {
	case *events.CallOfferNotice:
		meta, origin = e.BasicCallMeta, callPrivate
		if e.Type == "group" {
			origin = callGroup
		}
	case *events.CallOffer:
		meta, origin = e.BasicCallMeta, callPrivate
		if isGroupOffer(e.Data) {
			origin = callGroup
		}
	case *events.CallPreAccept:
		meta = e.BasicCallMeta
	case *events.CallAccept:
		meta = e.BasicCallMeta
	case *events.CallTransport:
		meta = e.BasicCallMeta
	case *events.CallRelayLatency:
		meta = e.BasicCallMeta
	case *events.CallReject:
		meta = e.BasicCallMeta
	case *events.CallTerminate:
		meta = e.BasicCallMeta
	}
	if !meta.GroupJID.IsEmpty() {
		origin = callJIDString(meta.GroupJID)
	}
	return s.recordCallOrigin(id, meta.CallID, origin)
}

// isGroupOffer recognizes a group call that comes as a regular offer, which may not say the group.
func isGroupOffer(offer *waBinary.Node) bool {
	if offer == nil {
		return false
	}
	_, isGroup := offer.GetOptionalChildByTag("group_info")
	return isGroup
}

func (s *Whatsmiau) recordCallOrigin(id, callID, origin string) (save func()) {
	// Calls without an ID cannot be told apart.
	if callID == "" || origin == "" {
		return nil
	}
	key := callOriginKey(id, callID)
	now := time.Now()
	s.callOrigins.remember(key, origin, now)
	return func() { s.callOrigins.find(key, now) }
}

// resolveCallOrigin fills in the group that a signal does not carry and reports whether the origin of
// the call is known. The group may still be unknown for a group call.
func (s *Whatsmiau) resolveCallOrigin(id string, data *WookCallData) (known bool) {
	if data.GroupJID != "" {
		data.IsGroup = true
		return true
	}
	if data.CallID == "" {
		// There is no other signal to look for, and an offer without a group is a private call.
		return data.IsGroup || data.Status == "offer"
	}
	origin, checked := s.callOrigins.find(callOriginKey(id, data.CallID), time.Now())
	if strings.HasSuffix(origin, "@"+types.GroupServer) {
		data.GroupJID = origin
	}
	data.IsGroup = data.IsGroup || origin == callGroup || origin == callGroups || data.GroupJID != ""
	return data.IsGroup || origin == callPrivate && checked
}

// callFiltered reports whether groupsOnly or groupsAllow keeps the call out of the webhook. With a
// list, a signal of unknown origin is not sent, since it may belong to a group outside the list.
func callFiltered(instance *models.Instance, data *WookCallData, originKnown bool) bool {
	if data.IsGroup {
		return groupFiltered(instance, data.GroupJID)
	}
	return groupsOnly(instance) || !originKnown && len(instance.GroupsAllow) > 0
}
