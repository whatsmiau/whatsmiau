package whatsmiau

import (
	"testing"
	"time"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waWeb"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"google.golang.org/protobuf/proto"
)

func wrapFP(m *waE2E.Message) *waE2E.FutureProofMessage { return &waE2E.FutureProofMessage{Message: m} }

// Wrappers whatsmeow v1.4.0+ opens, alone and nested. Before, these arrived as messageType "unknown".
func wrappedWebhookCases() []struct {
	name        string
	raw         *waE2E.Message
	wantType    string
	wantSpoiler bool
} {
	text := func() *waE2E.Message {
		return &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("hello")}}
	}
	image := func() *waE2E.Message {
		return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("cap")}}
	}
	audio := func() *waE2E.Message { return &waE2E.Message{AudioMessage: &waE2E.AudioMessage{}} }
	eph := func(m *waE2E.Message) *waE2E.Message { return &waE2E.Message{EphemeralMessage: wrapFP(m)} }
	return []struct {
		name        string
		raw         *waE2E.Message
		wantType    string
		wantSpoiler bool
	}{
		{"spoiler text", &waE2E.Message{SpoilerMessage: wrapFP(text())}, "conversation", true},
		{"spoiler image", &waE2E.Message{SpoilerMessage: wrapFP(image())}, "imageMessage", true},
		{"ephemeral spoiler image", eph(&waE2E.Message{SpoilerMessage: wrapFP(image())}), "imageMessage", true},
		{"spoiler ephemeral text", &waE2E.Message{SpoilerMessage: wrapFP(eph(text()))}, "conversation", true},
		{"group mentioned text", &waE2E.Message{GroupMentionedMessage: wrapFP(text())}, "conversation", false},
		{"audio sticker", &waE2E.Message{AudioStickerMessage: wrapFP(audio())}, "audioMessage", false},
		{"view once ephemeral image", &waE2E.Message{ViewOnceMessage: wrapFP(eph(image()))}, "imageMessage", false},
		{"document with caption ephemeral document", &waE2E.Message{DocumentWithCaptionMessage: wrapFP(eph(&waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{FileName: proto.String("f.pdf")}}))}, "documentMessage", false},
		{"lottie ephemeral sticker", &waE2E.Message{LottieStickerMessage: wrapFP(eph(&waE2E.Message{StickerMessage: &waE2E.StickerMessage{}}))}, "stickerMessage", false},
		{"plain text", text(), "conversation", false},
	}
}

func TestWrappedMessagesLiveWebhook(t *testing.T) {
	useWebhookTestRedis(t)
	for _, tt := range wrappedWebhookCases() {
		t.Run(tt.name, func(t *testing.T) {
			service := undecryptableTestService()
			service.emitter = make(chan emitter, 4)
			instance := upsertInstance()
			evt := (&events.Message{
				Info: types.MessageInfo{
					MessageSource: types.MessageSource{
						Chat:   types.NewJID("5511888888888", types.DefaultUserServer),
						Sender: types.NewJID("5511888888888", types.DefaultUserServer),
					},
					ID:        "3EB0WRAPPED",
					Timestamp: time.Unix(1764720000, 0),
				},
				RawMessage: tt.raw,
			}).UnwrapRaw()
			service.handleMessageEvent("instance-1", instance, evt, webhookEventMap(instance.Webhook.Events))
			got := emittedMessages(service)
			if len(got) != 1 {
				t.Fatalf("got %d upserts, want 1", len(got))
			}
			if got[0].MessageType != tt.wantType || got[0].IsSpoiler != tt.wantSpoiler {
				t.Fatalf("got type=%q isSpoiler=%v, want type=%q isSpoiler=%v", got[0].MessageType, got[0].IsSpoiler, tt.wantType, tt.wantSpoiler)
			}
		})
	}
}

func TestWrappedMessagesHistory(t *testing.T) {
	for _, tt := range wrappedWebhookCases() {
		t.Run(tt.name, func(t *testing.T) {
			service := undecryptableTestService()
			web := &waWeb.WebMessageInfo{
				Key:              &waCommon.MessageKey{RemoteJID: proto.String("5511888888888@s.whatsapp.net"), ID: proto.String("3EB0WRAPPED")},
				Message:          tt.raw,
				MessageTimestamp: proto.Uint64(1764720000),
			}
			data := service.buildMessageDataFromHistory(web, "", "")
			if data == nil {
				t.Fatal("history message dropped")
			}
			if data.MessageType != tt.wantType || data.IsSpoiler != tt.wantSpoiler {
				t.Fatalf("got type=%q isSpoiler=%v, want type=%q isSpoiler=%v", data.MessageType, data.IsSpoiler, tt.wantType, tt.wantSpoiler)
			}
		})
	}
}
