package whatsmiau

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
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
					synctest.Wait()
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
			_ = s.ChatPresence(request)
			synctest.Wait()
		}
		if want := []types.JID{first, second}; !slices.Equal(lids.asked, want) {
			t.Fatalf("looked up %v, want %v", lids.asked, want)
		}
	})
}

// An earlier query holds the lock of the real LID store. Waiting for that lock
// ignores the context, so the lookup must give up on its own.
func TestPresenceLookupWithBusyLIDStore(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	lids := sqlstore.NewWithDB(db, "sqlite3", nil).LIDMap

	holding, release := context.WithCancel(context.Background())
	held := make(chan struct{})
	go func() {
		defer close(held)
		_, _ = lids.GetLIDForPN(holding, testPN)
	}()
	for db.Stats().WaitCount == 0 {
		time.Sleep(time.Millisecond)
	}

	s := lidMappedService(t)
	client, _ := s.clients.Load("instance-1")
	client.Store.LIDs = lids
	const limit = 100 * time.Millisecond
	var wg sync.WaitGroup
	for range 2 * cap(typingLookupSlots) {
		for _, lookup := range []func(context.Context, *whatsmeow.Client, types.JID) types.JID{s.presenceJID, typingJID} {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(context.Background(), limit)
				defer cancel()
				start := time.Now()
				if got := lookup(ctx, client, testPN); got != testPN {
					t.Errorf("got %s, want %s", got, testPN)
				}
				if elapsed := time.Since(start); elapsed > limit+time.Second {
					t.Errorf("lookup took %s", elapsed)
				}
			})
		}
	}
	wg.Wait()
	if pending := len(typingLookupSlots); pending != cap(typingLookupSlots) {
		t.Errorf("%d lookups pending, want %d", pending, cap(typingLookupSlots))
	}

	// Once the lock is free the abandoned lookups end.
	release()
	<-held
	for deadline := time.Now().Add(10 * time.Second); len(typingLookupSlots) > 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d lookups still pending", len(typingLookupSlots))
		}
	}
}

func TestBoundedLookupSurvivesPanic(t *testing.T) {
	got := boundedLookup(context.Background(), testPN, func(context.Context) types.JID { panic("test") })
	if got != testPN || len(typingLookupSlots) != 0 {
		t.Fatalf("got %s with %d slots taken", got, len(typingLookupSlots))
	}
}

type countingLIDStore struct {
	mappedLIDStore
	asked []types.JID
}

func (l *countingLIDStore) GetLIDForPN(ctx context.Context, pn types.JID) (types.JID, error) {
	l.asked = append(l.asked, pn)
	return l.mappedLIDStore.GetLIDForPN(ctx, pn)
}

// Each address is read from the store once.
func TestPresenceLookupReadsStoreOnce(t *testing.T) {
	other := types.NewJID("14155550100", types.DefaultUserServer)
	fetched := types.NewJID("987654321098765", types.HiddenUserServer)
	for _, tc := range []struct {
		name               string
		to, resolved, want types.JID
		asked              []types.JID
		queries            int
	}{
		{name: "stored LID", to: testPN, want: testLID, asked: []types.JID{testPN}},
		{name: "number unchanged", to: other, resolved: other, want: fetched, asked: []types.JID{other}, queries: 1},
		{name: "other number with stored LID", to: other, resolved: testPN, want: testLID, asked: []types.JID{other, testPN}},
		{name: "resolved to a LID", to: other, resolved: testLID, want: testLID, asked: []types.JID{other}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lids := &countingLIDStore{mappedLIDStore: mappedLIDStore{&store.NoopStore{}}}
			queries := 0
			got := lookupPresenceJID(context.Background(), tc.to, lids, func(context.Context, types.JID) types.JID {
				if tc.resolved.IsEmpty() {
					t.Error("a stored LID needs no resolution")
				}
				return tc.resolved
			}, func(_ context.Context, jids []types.JID) (map[types.JID]types.UserInfo, error) {
				queries++
				return map[types.JID]types.UserInfo{jids[0]: {LID: fetched}}, nil
			})
			if got != tc.want || queries != tc.queries || !slices.Equal(lids.asked, tc.asked) {
				t.Fatalf("got %s, %d queries, reads %v; want %s, %d, %v", got, queries, lids.asked, tc.want, tc.queries, tc.asked)
			}
		})
	}
}

// ChatPresence without a context is public API.
var _ func(*Whatsmiau, *ChatPresenceRequest) error = (*Whatsmiau).ChatPresence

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
