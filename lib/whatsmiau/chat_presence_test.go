package whatsmiau

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// The client is offline: the server lookups fail and the stored LID is used.
func TestPresenceJIDMatchesMessageDestination(t *testing.T) {
	s := lidMappedService(t)
	client, _ := s.clients.Load("instance-1")
	unmapped := types.NewJID("14155550100", types.DefaultUserServer)
	group := types.NewJID("120363000000000000", types.GroupServer)
	for _, tc := range []struct {
		name     string
		to, want types.JID
	}{
		{name: "stored LID", to: testPN, want: testLID},
		{name: "already a LID", to: testLID, want: testLID},
		{name: "lookup failure", to: unmapped, want: unmapped},
		{name: "group", to: group, want: group},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			if got := s.presenceJID(context.Background(), client, tc.to); got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
			if elapsed := time.Since(start); elapsed > typingLookupTimeout+time.Second {
				t.Fatalf("lookup took %s", elapsed)
			}
		})
	}
}

// slowLIDStore records the numbers looked up and answers only when the context
// ends, like a stuck database.
type slowLIDStore struct {
	*store.NoopStore
	asked []types.JID
}

func (l *slowLIDStore) GetLIDForPN(ctx context.Context, pn types.JID) (types.JID, error) {
	l.asked = append(l.asked, pn)
	<-ctx.Done()
	return types.EmptyJID, ctx.Err()
}

// All the lookup steps share one limit, including the stored LID. Afterwards the
// original number is used without further lookups.
func TestPresenceLookupIsBounded(t *testing.T) {
	for _, tc := range []struct {
		name          string
		caller, limit time.Duration
	}{
		{name: "own limit", caller: time.Hour, limit: typingLookupTimeout},
		{name: "shorter caller limit", caller: time.Second, limit: time.Second},
	} {
		for name, lookup := range map[string]func(context.Context, *Whatsmiau, *whatsmeow.Client) types.JID{
			"presence": func(ctx context.Context, s *Whatsmiau, client *whatsmeow.Client) types.JID {
				return s.presenceJID(ctx, client, testPN)
			},
			"sendText": func(ctx context.Context, _ *Whatsmiau, client *whatsmeow.Client) types.JID {
				return typingJID(ctx, client, testPN)
			},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					s := lidMappedService(t)
					client, _ := s.clients.Load("instance-1")
					lids := &slowLIDStore{NoopStore: &store.NoopStore{}}
					client.Store.LIDs = lids
					ctx, cancel := context.WithTimeout(context.Background(), tc.caller)
					defer cancel()

					start := time.Now()
					got := lookup(ctx, s, client)
					if elapsed := time.Since(start); elapsed != tc.limit {
						t.Errorf("lookup took %s, want %s", elapsed, tc.limit)
					}
					if got != testPN || len(lids.asked) != 1 {
						t.Errorf("got %s after %d lookups, want %s after 1", got, len(lids.asked), testPN)
					}
				})
			})
		}
	}
}

// A caller may reuse the request for another recipient.
func TestChatPresenceResolvesEachCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := lidMappedService(t)
		client, _ := s.clients.Load("instance-1")
		lids := &slowLIDStore{NoopStore: &store.NoopStore{}}
		client.Store.LIDs = lids
		first, second := types.NewJID("14155550100", types.DefaultUserServer), types.NewJID("14155550101", types.DefaultUserServer)
		request := &ChatPresenceRequest{InstanceID: "instance-1", Presence: types.ChatPresenceComposing}
		for _, to := range []types.JID{first, second} {
			request.RemoteJID = &to
			_ = s.ChatPresence(context.Background(), request)
		}
		if want := []types.JID{first, second}; !slices.Equal(lids.asked, want) {
			t.Fatalf("looked up %v, want %v", lids.asked, want)
		}
	})
}

func TestSendPresencePause(t *testing.T) {
	type sent struct {
		to    types.JID
		state types.ChatPresence
		media types.ChatPresenceMedia
		after time.Duration
	}
	const delay = 3 * time.Second
	composing := sent{to: testPN, state: types.ChatPresenceComposing, media: types.ChatPresenceMediaAudio}
	for _, tc := range []struct {
		name  string
		pause time.Duration
		err   error
		want  []sent
	}{
		{name: "paused at the same address", pause: delay, want: []sent{composing, {to: testPN, state: types.ChatPresencePaused, after: delay}}},
		{name: "no delay", want: []sent{composing}},
		{name: "indicator not sent", pause: delay, err: errors.New("offline"), want: []sent{composing}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var got []sent
				to := testPN
				request := &ChatPresenceRequest{RemoteJID: &to, Presence: types.ChatPresenceComposing, Media: types.ChatPresenceMediaAudio, PauseAfter: tc.pause}
				ctx, cancel := context.WithCancel(context.Background())
				err := sendPresence(ctx, to, request, func(ctx context.Context, to types.JID, state types.ChatPresence, media types.ChatPresenceMedia) error {
					if ctx.Err() != nil {
						t.Error("the pause must outlive the request")
					}
					got = append(got, sent{to, state, media, time.Since(start)})
					return tc.err
				})
				if !errors.Is(err, tc.err) {
					t.Fatalf("got error %v, want %v", err, tc.err)
				}
				// The request ends and is reused before the pause.
				cancel()
				to, request.Presence = testLID, types.ChatPresenceComposing
				time.Sleep(delay + time.Second)
				synctest.Wait()
				if !slices.Equal(got, tc.want) {
					t.Fatalf("sent %v, want %v", got, tc.want)
				}
			})
		})
	}
}
