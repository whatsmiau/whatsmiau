package whatsmiau

// Invariants of the recovered-message dedupe (handleMessageEvent + recoveredDedupeKey). Each test names
// the rule it protects. Rule of thumb: a recovered copy may only hide a later copy of the same message
// once it was delivered complete; when in doubt the dedupe must let a duplicate through, never lose one.

import (
	"sync"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/verbeux-ai/whatsmiau/models"
	"google.golang.org/protobuf/proto"
)

func upsertInstance(events ...string) *models.Instance {
	if len(events) == 0 {
		events = []string{"MESSAGES_UPSERT"}
	}
	return &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: events}}
}

// recoveredRaw builds a recovered copy the way whatsmeow dispatches it (RawMessage, then UnwrapRaw).
func recoveredRaw(msg *waE2E.Message, retryCount int, requestID types.MessageID) *events.Message {
	return (&events.Message{
		Info:                 undecryptableGroupEvent().Info,
		RawMessage:           msg,
		RetryCount:           retryCount,
		UnavailableRequestID: requestID,
	}).UnwrapRaw()
}

func imageMessage() *waE2E.Message {
	// No direct path: the download fails at once, offline, like a copy whose media cannot be fetched.
	return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg"), Caption: proto.String("photo")}}
}

// Rule: a recovered media copy delivered without the media the instance asked for (download or upload
// failed) does not hide the next copy, which may still bring it.
func TestRecoveredCopyMissingRequestedMediaDoesNotHideTheNextCopy(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	instance := upsertInstance()
	base64 := true
	instance.Webhook.Base64 = &base64
	eventMap := webhookEventMap(instance.Webhook.Events)

	service.handleMessageEvent("instance-1", instance, recoveredRaw(imageMessage(), 0, "REQ-1"), eventMap)
	service.handleMessageEvent("instance-1", instance, recoveredRaw(imageMessage(), 1, ""), eventMap)
	if got := emittedMessages(service); len(got) != 2 {
		t.Fatalf("messages.upsert sent %d times, want 2 (the first copy has no media, so it must not hide the second)", len(got))
	}
}

// Rule: when the instance asks for no media (no base64, no storage), a media copy is complete without
// it, so its duplicate is still dropped.
func TestRecoveredMediaCopyIsDeduplicatedWhenNoMediaIsRequested(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	instance := upsertInstance()
	eventMap := webhookEventMap(instance.Webhook.Events)

	service.handleMessageEvent("instance-1", instance, recoveredRaw(imageMessage(), 0, "REQ-1"), eventMap)
	service.handleMessageEvent("instance-1", instance, recoveredRaw(imageMessage(), 1, ""), eventMap)
	if got := emittedMessages(service); len(got) != 1 {
		t.Fatalf("messages.upsert sent %d times, want 1", len(got))
	}
}

// Rule: a copy that reached no upsert webhook (instance not subscribed at that moment) is not handled.
func TestRecoveredCopyBeforeSubscribingDoesNotHideTheNextCopy(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	conversation := "hello"
	msg := &waE2E.Message{Conversation: &conversation}

	unsubscribed := upsertInstance("MESSAGES_UNDECRYPTABLE")
	service.handleMessageEvent("instance-1", unsubscribed, recoveredRaw(msg, 0, "REQ-1"), webhookEventMap(unsubscribed.Webhook.Events))
	subscribed := upsertInstance()
	service.handleMessageEvent("instance-1", subscribed, recoveredRaw(msg, 1, ""), webhookEventMap(subscribed.Webhook.Events))
	if got := emittedMessages(service); len(got) != 1 {
		t.Fatalf("messages.upsert sent %d times, want 1", len(got))
	}
}

// Rule: deletes are never deduplicated (repeating one is harmless; dropping one is not).
func TestRecoveredDeleteIsNeverDeduplicated(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	instance := upsertInstance("MESSAGES_UPSERT", "MESSAGES_DELETE")
	eventMap := webhookEventMap(instance.Webhook.Events)
	revoke := &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type: waE2E.ProtocolMessage_REVOKE.Enum(),
		Key:  &waCommon.MessageKey{RemoteJID: proto.String(undecryptableGroupEvent().Info.Chat.String()), ID: proto.String("3EB0DELETED")},
	}}
	service.handleMessageEvent("instance-1", instance, recoveredRaw(revoke, 1, ""), eventMap)
	service.handleMessageEvent("instance-1", instance, recoveredRaw(revoke, 0, "REQ-1"), eventMap)
	got := emittedEvents(service)
	if len(got) != 2 || got[0] != WookMessagesDelete || got[1] != WookMessagesDelete {
		t.Fatalf("emitted %v, want two messages.delete", got)
	}
}

// Rule: two valid copies of a status reaction are deduplicated like any other upsert.
func TestRecoveredStatusReactionIsUpsertedOnce(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	instance := upsertInstance()
	eventMap := webhookEventMap(instance.Webhook.Events)
	reaction := func(retryCount int) *events.Message {
		evt := recoveredRaw(&waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{
			Key:  &waCommon.MessageKey{RemoteJID: proto.String(types.StatusBroadcastJID.String()), FromMe: proto.Bool(true), ID: proto.String("3EB0MYSTATUS")},
			Text: proto.String("❤"),
		}}, retryCount, "")
		evt.Info.Chat = types.StatusBroadcastJID
		evt.Info.IsGroup = false
		evt.Info.StanzaTag = "status"
		return evt
	}
	service.handleMessageEvent("instance-1", instance, reaction(1), eventMap)
	service.handleMessageEvent("instance-1", instance, reaction(2), eventMap)
	if got := emittedMessages(service); len(got) != 1 {
		t.Fatalf("messages.upsert sent %d times, want 1", len(got))
	}
}

// Rule: copies handled at the same time still produce exactly one upsert (run with -race).
func TestConcurrentRecoveredCopiesAreUpsertedOnce(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 32)
	instance := upsertInstance()
	eventMap := webhookEventMap(instance.Webhook.Events)
	conversation := "hello"

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			var requestID types.MessageID
			if i%2 == 0 {
				requestID = "REQ-1"
			}
			service.handleMessageEvent("instance-1", instance, recoveredRaw(&waE2E.Message{Conversation: &conversation}, i%2, requestID), eventMap)
		}()
	}
	close(start)
	wg.Wait()
	if got := emittedMessages(service); len(got) != 1 {
		t.Fatalf("messages.upsert sent %d times, want 1", len(got))
	}
}

// Rule: checking for a duplicate never records the message, and records expire.
func TestRecoveredDedupeLookupDoesNotRecordAndExpires(t *testing.T) {
	var d undecryptableDedupe
	now := time.Unix(1764720000, 0)
	if d.has("k", now) {
		t.Fatal("empty dedupe reported a key")
	}
	if d.has("k", now) || !d.first("k", now) {
		t.Fatal("has recorded the key")
	}
	if !d.has("k", now.Add(undecryptableDedupeTTL-time.Second)) {
		t.Fatal("recorded key was not found before it expired")
	}
	if d.has("k", now.Add(undecryptableDedupeTTL)) {
		t.Fatal("expired key was still reported")
	}
}
