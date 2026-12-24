package whatsmiau

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
)

func TestSendTextTypingUsesResolvedJIDAndWaitsAfterPresenceFailure(t *testing.T) {
	recipient := types.NewJID("123456789012345", types.HiddenUserServer)
	var called bool
	start := time.Now()
	err := sendTextTyping(context.Background(), recipient, 25*time.Millisecond, func(_ context.Context, jid types.JID, state types.ChatPresence, media types.ChatPresenceMedia) error {
		called = true
		if jid != recipient || state != types.ChatPresenceComposing || media != types.ChatPresenceMediaText {
			t.Fatalf("unexpected presence: %s %s %s", jid, state, media)
		}
		return errors.New("presence unavailable")
	})
	if err != nil || !called || time.Since(start) < 25*time.Millisecond {
		t.Fatalf("presence called=%v err=%v elapsed=%v", called, err, time.Since(start))
	}
}

func TestSendTextTypingSkipsChannelsButWaits(t *testing.T) {
	recipient := types.NewJID("1234567890", types.NewsletterServer)
	start := time.Now()
	err := sendTextTyping(context.Background(), recipient, 25*time.Millisecond, func(context.Context, types.JID, types.ChatPresence, types.ChatPresenceMedia) error {
		t.Fatal("presence must not be sent to a channel")
		return nil
	})
	if err != nil || time.Since(start) < 25*time.Millisecond {
		t.Fatalf("err=%v elapsed=%v", err, time.Since(start))
	}
}

func TestSendTextTypingHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := sendTextTyping(ctx, types.NewJID("1234567890", types.DefaultUserServer), time.Hour, func(context.Context, types.JID, types.ChatPresence, types.ChatPresenceMedia) error { return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}
