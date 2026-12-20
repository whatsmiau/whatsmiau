package whatsmiau

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"testing"

	"github.com/verbeux-ai/whatsmiau/services"
)

func TestCachePollOptionsStoresEveryChatForm(t *testing.T) {
	useWebhookTestRedis(t)

	cachePollOptions([]string{"5548999990000@s.whatsapp.net", "123456@lid", "", "123456@lid"}, "POLL1", []string{"Opção A", "Opção B"})

	for _, chat := range []string{"5548999990000@s.whatsapp.net", "123456@lid"} {
		data, err := services.Redis().Get(context.Background(), pollCacheKey(chat, "POLL1")).Bytes()
		if err != nil {
			t.Fatalf("no cache for %s: %v", chat, err)
		}
		var entry PollCreationEntry
		if err := json.Unmarshal(data, &entry); err != nil {
			t.Fatalf("decode %s: %v", chat, err)
		}
		if len(entry.Options) != 2 || entry.Options[1].Name != "Opção B" || entry.Options[1].Hash != sha256.Sum256([]byte("Opção B")) {
			t.Fatalf("unexpected entry for %s: %+v", chat, entry)
		}
	}

	if n, _ := services.Redis().Exists(context.Background(), pollCacheKey("", "POLL1")).Result(); n != 0 {
		t.Fatalf("empty chat form was cached")
	}
}
