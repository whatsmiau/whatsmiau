package whatsmiau

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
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

func TestTypingJIDMatchesMessageDestination(t *testing.T) {
	unmapped := types.NewJID("14155550100", types.DefaultUserServer)
	fetched := types.NewJID("987654321098765", types.HiddenUserServer)
	group := types.NewJID("120363000000000000", types.GroupServer)
	for _, tc := range []struct {
		name    string
		to      types.JID
		info    map[types.JID]types.UserInfo
		err     error
		want    types.JID
		queries int
	}{
		{name: "stored LID", to: testPN, want: testLID},
		{name: "LID from server", to: unmapped, info: map[types.JID]types.UserInfo{unmapped: {LID: fetched}}, want: fetched, queries: 1},
		{name: "no LID", to: unmapped, want: unmapped, queries: 1},
		{name: "query failure", to: unmapped, err: errors.New("offline"), want: unmapped, queries: 1},
		{name: "already a LID", to: testLID, want: testLID},
		{name: "group", to: group, want: group},
		{name: "channel", to: testNewsletterJID, want: testNewsletterJID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queries := 0
			got := lookupTypingJID(context.Background(), tc.to, mappedLIDStore{&store.NoopStore{}}, func(ctx context.Context, _ []types.JID) (map[types.JID]types.UserInfo, error) {
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > typingLookupTimeout {
					t.Error("the LID query must be bounded")
				}
				queries++
				return tc.info, tc.err
			})
			if got != tc.want || queries != tc.queries {
				t.Fatalf("got %s after %d queries, want %s after %d", got, queries, tc.want, tc.queries)
			}
		})
	}
}

// An instance waiting for its QR code has no LID store yet.
func TestTypingJIDWithUnpairedDevice(t *testing.T) {
	for name, client := range map[string]*whatsmeow.Client{
		"no store":     {},
		"no LID store": whatsmeow.NewClient(&store.Device{}, nil),
	} {
		if got := typingJID(context.Background(), client, testPN); got != testPN {
			t.Errorf("%s: got %s, want %s", name, got, testPN)
		}
	}
}

// The clients are offline, so the error tells which one tried to send: only
// the replacement has no session.
func TestSendTextReloadsClientAfterDelay(t *testing.T) {
	const instanceID = "instance-1"
	for _, tc := range []struct {
		name            string
		change          func(*Whatsmiau)
		wantNotLoggedIn bool
		wantNoClient    bool
	}{
		{name: "unchanged", change: func(*Whatsmiau) {}},
		{name: "replaced", change: func(s *Whatsmiau) {
			s.clients.Store(instanceID, whatsmeow.NewClient(&store.Device{}, nil))
		}, wantNotLoggedIn: true},
		{name: "removed", change: func(s *Whatsmiau) { s.clients.Delete(instanceID) }, wantNoClient: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := lidMappedService(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			to := testLID
			timer := time.AfterFunc(50*time.Millisecond, func() { tc.change(s) })
			defer timer.Stop()
			_, err := s.SendText(ctx, &SendText{InstanceID: instanceID, RemoteJID: &to, Text: "hi", Delay: 300 * time.Millisecond})
			if err == nil || errors.Is(err, whatsmeow.ErrNotLoggedIn) != tc.wantNotLoggedIn || errors.Is(err, whatsmeow.ErrClientIsNil) != tc.wantNoClient {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
