package whatsmiau

import (
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/interfaces"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"golang.org/x/net/context"
	"google.golang.org/protobuf/proto"
)

// pausedRepository holds the result of its first read until release is closed.
type pausedRepository struct {
	interfaces.InstanceRepository
	once          sync.Once
	read, release chan struct{}
}

func (r *pausedRepository) List(ctx context.Context, id string) ([]models.Instance, error) {
	res, err := r.InstanceRepository.List(ctx, id)
	r.once.Do(func() {
		close(r.read)
		<-r.release
	})
	return res, err
}

func TestReadBeforeInvalidationIsNotCached(t *testing.T) {
	on, off, enabled := true, false, true
	for name, tc := range map[string]struct {
		before, after *bool
		wantPrivate   int
	}{
		"turned on":  {nil, &on, 0},
		"turned off": {&on, &off, 1},
	} {
		t.Run(name, func(t *testing.T) {
			client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
			t.Cleanup(func() { _ = client.Close() })
			stored := instances.NewRedis(client)
			if err := stored.Create(context.Background(), &models.Instance{ID: "instance-1", GroupsOnly: tc.before,
				Webhook: models.InstanceWebhook{Enabled: &enabled, Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}); err != nil {
				t.Fatal(err)
			}
			repo := &pausedRepository{InstanceRepository: stored, read: make(chan struct{}), release: make(chan struct{})}
			s := lidMappedService(t)
			s.repo = repo
			s.instanceCache = xsync.NewMap[string, models.Instance]()
			s.handlerSemaphore = make(chan struct{}, 2)

			done := make(chan struct{})
			// The event whose own read was crossed by the update.
			go func() {
				s.Handle("instance-1")(messageIn(testPN, &waE2E.Message{Conversation: proto.String("hi")}))
				for range cap(s.handlerSemaphore) {
					s.handlerSemaphore <- struct{}{}
				}
				for range cap(s.handlerSemaphore) {
					<-s.handlerSemaphore
				}
				close(done)
			}()
			<-repo.read
			if _, err := stored.Update(context.Background(), "instance-1", &models.Instance{ID: "instance-1", GroupsOnly: tc.after}); err != nil {
				t.Fatal(err)
			}
			s.InvalidateInstanceCache("instance-1")
			close(repo.release)
			<-done
			if got := len(s.emitter); got != tc.wantPrivate {
				t.Errorf("message waiting for the read: %d webhooks, want %d", got, tc.wantPrivate)
			}
			for len(s.emitter) > 0 {
				<-s.emitter
			}

			sent := func(chat types.JID) int {
				s.Handle("instance-1")(messageIn(chat, &waE2E.Message{Conversation: proto.String("hi")}))
				for range cap(s.handlerSemaphore) { // the handler finished
					s.handlerSemaphore <- struct{}{}
				}
				for range cap(s.handlerSemaphore) {
					<-s.handlerSemaphore
				}
				count := len(s.emitter)
				for len(s.emitter) > 0 {
					<-s.emitter
				}
				return count
			}
			if got := sent(testPN); got != tc.wantPrivate {
				t.Errorf("private message: %d webhooks, want %d", got, tc.wantPrivate)
			}
			if got := sent(testGroup); got != 1 {
				t.Errorf("group message: %d webhooks, want 1", got)
			}
			if _, cached := s.instanceCache.Load("instance-1"); !cached {
				t.Error("a read after the invalidation must be cached")
			}
		})
	}
}

// crossedRepository invalidates an instance during each of its first reads.
type crossedRepository struct {
	interfaces.InstanceRepository
	reads, crossings int
	invalidate       func()
}

func (r *crossedRepository) List(ctx context.Context, id string) ([]models.Instance, error) {
	r.reads++
	old := r.reads <= r.crossings
	if old {
		r.invalidate()
	}
	current := !old
	return []models.Instance{{ID: id, GroupsOnly: &current}}, ctx.Err()
}

func TestCrossedReadIsNeverUsed(t *testing.T) {
	for name, tc := range map[string]struct {
		invalidated string
		wantReads   int
	}{
		"same instance":  {"instance-1", 21},
		"other instance": {"instance-2", 1},
	} {
		t.Run(name, func(t *testing.T) {
			s := &Whatsmiau{instanceCache: xsync.NewMap[string, models.Instance]()}
			repo := &crossedRepository{crossings: 20, invalidate: func() { s.InvalidateInstanceCache(tc.invalidated) }}
			s.repo = repo
			got := s.getInstanceCached("instance-1")
			if got == nil || repo.reads != tc.wantReads || groupsOnly(got) != (tc.invalidated == "instance-1") {
				t.Fatalf("got %+v after %d reads, want %d", got, repo.reads, tc.wantReads)
			}
			if len(s.instanceReads) != 0 {
				t.Fatalf("reads left behind: %v", s.instanceReads)
			}
		})
	}
}

// readOnDelete reads the instance as an event would, just before it is deleted.
type readOnDelete struct {
	interfaces.InstanceRepository
	read func()
}

func (r readOnDelete) Delete(ctx context.Context, id string) error {
	r.read()
	return r.InstanceRepository.Delete(ctx, id)
}

func TestDeletedInstanceIsNotCached(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = client.Close() })
	stored, on := instances.NewRedis(client), true
	if err := stored.Create(context.Background(), &models.Instance{ID: "instance-1"}); err != nil {
		t.Fatal(err)
	}
	s := &Whatsmiau{
		clients: xsync.NewMap[string, *whatsmeow.Client](), lockConnection: xsync.NewMap[string, *sync.Mutex](),
		qrCache: xsync.NewMap[string, string](), pairingCache: xsync.NewMap[string, string](), pairingErrorCache: xsync.NewMap[string, string](),
		observerRunning: xsync.NewMap[string, *whatsmeow.Client](), instanceCache: xsync.NewMap[string, models.Instance](),
		connectPhoneNumber: xsync.NewMap[string, string](),
	}
	s.repo = readOnDelete{stored, func() { s.getInstanceCached("instance-1") }}
	if err := s.Delete(context.Background(), "instance-1"); err != nil {
		t.Fatal(err)
	}
	if err := stored.Create(context.Background(), &models.Instance{ID: "instance-1", GroupsOnly: &on}); err != nil {
		t.Fatal(err)
	}
	if got := s.getInstanceCached("instance-1"); got == nil || !groupsOnly(got) {
		t.Fatalf("got the settings of the deleted instance: %+v", got)
	}
}

func TestConcurrentReadsNeverKeepOldSettings(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = client.Close() })
	repo := instances.NewRedis(client)
	if err := repo.Create(context.Background(), &models.Instance{ID: "instance-1"}); err != nil {
		t.Fatal(err)
	}
	s := &Whatsmiau{repo: repo, instanceCache: xsync.NewMap[string, models.Instance]()}
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					s.getInstanceCached("instance-1")
				}
			}
		})
	}
	deadline := time.Now().Add(time.Second)
	for i := 0; i < 300 && time.Now().Before(deadline); i++ {
		value := i%2 == 0
		if _, err := repo.Update(context.Background(), "instance-1", &models.Instance{ID: "instance-1", GroupsOnly: &value}); err != nil {
			t.Fatal(err)
		}
		s.InvalidateInstanceCache("instance-1")
		for range 5 {
			if got := s.getInstanceCached("instance-1"); got == nil || got.GroupsOnly == nil || *got.GroupsOnly != value {
				t.Fatalf("round %d: got %+v, want groupsOnly=%v", i, got, value)
			}
		}
	}
	close(stop)
	readers.Wait()
}
