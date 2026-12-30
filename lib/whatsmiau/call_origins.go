package whatsmiau

import (
	"context"
	"strings"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/verbeux-ai/whatsmiau/models"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
)

const (
	callOriginTTL          = 24 * time.Hour
	callOriginRedisTimeout = 2 * time.Second

	callPrivate = "private"
	callGroup   = "group" // a group call whose group is not known yet
)

// callOrigins remembers where each recent call comes from, because not every signal says it:
// callPrivate, callGroup or the JID of the group. Redis keeps a copy, so that a call in progress is
// still recognized after a restart.
type callOrigins struct {
	expiringCache[string]
	rdb *redis.Client // nil keeps the origins only in memory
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
	return 3
}

// remember keeps the most specific origin seen and reports whether it changed.
func (c *callOrigins) remember(key, origin string, now time.Time) (changed bool) {
	c.update(key, now, callOriginTTL, func(current string) string {
		if changed = callOriginRank(origin) > callOriginRank(current); changed {
			return origin
		}
		return current
	})
	return changed
}

// save adds the origin to the ones already in Redis, so the order of the writes does not matter.
func (c *callOrigins) save(key, origin string) {
	if c.rdb == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), callOriginRedisTimeout)
	defer cancel()
	if _, err := c.rdb.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.SAdd(ctx, key, origin)
		pipe.Expire(ctx, key, callOriginTTL)
		return nil
	}); err != nil {
		zap.L().Warn("failed to save call origin", zap.Error(err))
	}
}

// find returns an empty origin when it is unknown.
func (c *callOrigins) find(key string, now time.Time) string {
	origin, known := c.get(key, now)
	if known || c.rdb == nil {
		return origin
	}
	ctx, cancel := context.WithTimeout(context.Background(), callOriginRedisTimeout)
	defer cancel()
	saved, err := c.rdb.SMembers(ctx, key).Result()
	if err != nil {
		zap.L().Warn("failed to load call origin", zap.Error(err))
	}
	for _, origin := range saved {
		c.remember(key, origin, now)
	}
	origin, _ = c.get(key, now)
	return origin
}

// rememberCallOrigin runs in the order the signals arrive. It returns the function that saves a new
// origin in Redis, or nil.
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

func (s *Whatsmiau) recordCallOrigin(id, callID, origin string) (save func()) {
	// Calls without an ID cannot be told apart.
	if callID == "" || origin == "" {
		return nil
	}
	key := callOriginKey(id, callID)
	if !s.callOrigins.remember(key, origin, time.Now()) {
		return nil
	}
	return func() { s.callOrigins.save(key, origin) }
}

// resolveCallOrigin fills in the group that a signal does not carry and reports whether the origin of
// the call is known. The group may still be unknown for a group call.
func (s *Whatsmiau) resolveCallOrigin(id string, data *WookCallData) (known bool) {
	if data.GroupJID != "" {
		data.IsGroup = true
		return true
	}
	origin := s.callOrigins.find(callOriginKey(id, data.CallID), time.Now())
	if strings.HasSuffix(origin, "@"+types.GroupServer) {
		data.GroupJID = origin
	}
	data.IsGroup = data.IsGroup || origin == callGroup || data.GroupJID != ""
	// An offer without a group is a private call.
	return data.IsGroup || origin == callPrivate || data.Status == "offer"
}

// callFiltered reports whether groupsOnly or groupsAllow keeps the call out of the webhook. With a
// list, a signal of unknown origin is not sent, since it may belong to a group outside the list.
func callFiltered(instance *models.Instance, data *WookCallData, originKnown bool) bool {
	if data.IsGroup {
		return groupFiltered(instance, data.GroupJID)
	}
	return groupsOnly(instance) || !originKnown && len(instance.GroupsAllow) > 0
}
