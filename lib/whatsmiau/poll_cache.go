package whatsmiau

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/verbeux-ai/whatsmiau/services"
	"go.uber.org/zap"
)

const pollCacheTTL = 7 * 24 * time.Hour

// pollCacheKey is where a poll's options live, per chat and poll message id.
func pollCacheKey(chat, messageID string) string {
	return "poll:cache:" + chat + ":" + messageID
}

// cachePollOptions stores the SHA-256 of each option name so a vote, which only
// carries the hashes of the chosen options, can be turned back into names. It is
// written under every chat form given (empty ones are skipped).
func cachePollOptions(chats []string, messageID string, options []string) {
	entry := PollCreationEntry{
		Options:   make([]PollOptionHash, len(options)),
		CreatedAt: time.Now(),
	}
	for i, name := range options {
		entry.Options[i] = PollOptionHash{Name: name, Hash: sha256.Sum256([]byte(name))}
	}
	data, err := json.Marshal(entry)
	if err != nil {
		zap.L().Error("failed to marshal poll creation entry", zap.Error(err), zap.String("message_id", messageID))
		return
	}

	seen := map[string]bool{}
	for _, chat := range chats {
		if chat == "" || seen[chat] {
			continue
		}
		seen[chat] = true
		key := pollCacheKey(chat, messageID)
		if err := services.Redis().Set(context.Background(), key, data, pollCacheTTL).Err(); err != nil {
			zap.L().Error("failed to store poll creation in redis", zap.Error(err), zap.String("cache_key", key))
		}
	}
}
