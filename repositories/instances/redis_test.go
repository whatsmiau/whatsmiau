package instances

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/verbeux-ai/whatsmiau/models"
)

func newTestRepository(t *testing.T) (*RedisInstance, *redis.Client, *miniredis.Miniredis) {
	t.Helper()
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewRedis(client), client, server
}

func TestCreateIsAtomic(t *testing.T) {
	repo, _, _ := newTestRepository(t)
	ctx := context.Background()

	if err := repo.Create(ctx, &models.Instance{ID: "same"}); err != nil {
		t.Fatalf("first create: %v", err)
	}
	if err := repo.Create(ctx, &models.Instance{ID: "same"}); !errors.Is(err, ErrorAlreadyExists) {
		t.Fatalf("second create error = %v, want ErrorAlreadyExists", err)
	}
}

type deleteBeforeConditionalSetHook struct {
	server *miniredis.Miniredis
	key    string
}

func (deleteBeforeConditionalSetHook) BeforeProcess(ctx context.Context, _ redis.Cmder) (context.Context, error) {
	return ctx, nil
}

func (deleteBeforeConditionalSetHook) AfterProcess(context.Context, redis.Cmder) error {
	return nil
}

func (h deleteBeforeConditionalSetHook) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	h.server.Del(h.key)
	return ctx, nil
}

func (deleteBeforeConditionalSetHook) AfterProcessPipeline(context.Context, []redis.Cmder) error {
	return nil
}

func TestUpdateDoesNotResurrectDeletedKey(t *testing.T) {
	repo, client, server := newTestRepository(t)
	ctx := context.Background()
	instance := &models.Instance{ID: "race"}

	if err := repo.Create(ctx, instance); err != nil {
		t.Fatalf("create: %v", err)
	}
	client.AddHook(deleteBeforeConditionalSetHook{server: server, key: repo.key(instance.ID)})

	_, err := repo.Update(ctx, instance.ID, &models.Instance{RemoteJID: "123@s.whatsapp.net"})
	if !errors.Is(err, ErrorNotFound) {
		t.Fatalf("update error = %v, want ErrorNotFound", err)
	}
	if server.Exists(repo.key(instance.ID)) {
		t.Fatal("conditional update resurrected the deleted Redis key")
	}
}

func TestDeleteReportsMissingInstance(t *testing.T) {
	repo, _, _ := newTestRepository(t)
	if err := repo.Delete(context.Background(), "missing"); !errors.Is(err, ErrorNotFound) {
		t.Fatalf("delete error = %v, want ErrorNotFound", err)
	}
}

func TestListReadsLegacyInstanceWithOneRedisCommand(t *testing.T) {
	repo, client, server := newTestRepository(t)
	ctx := context.Background()
	const id = "existing-legacy"
	const record = `{"id":"existing-legacy","remoteJID":"123:1@s.whatsapp.net","webhook":{"enabled":false}}`
	key := repo.key(id)
	if err := server.Set(key, record); err != nil {
		t.Fatal(err)
	}
	server.SetTTL(key, time.Hour)
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	before := server.CommandCount()
	rows, err := repo.List(ctx, id)
	if err != nil || len(rows) != 1 {
		t.Fatalf("List(%q) returned %d rows, error %v", id, len(rows), err)
	}
	if got := server.CommandCount() - before; got != 1 {
		t.Fatalf("List(%q) issued %d Redis commands, want 1", id, got)
	}
	if row := rows[0]; row.ID != id || row.RemoteJID != "123:1@s.whatsapp.net" || row.SaveMedia != nil {
		t.Fatalf("legacy instance decoded incorrectly: %+v", row)
	}
	if raw, err := server.Get(key); err != nil || raw != record || server.TTL(key) != time.Hour {
		t.Fatal("the lookup changed the persisted record or its TTL")
	}
}

func TestListPreservesPatternAndMissingRecordBehavior(t *testing.T) {
	repo, _, server := newTestRepository(t)
	ctx := context.Background()
	for _, id := range []string{"customer-one", "customer-two"} {
		if err := repo.Create(ctx, &models.Instance{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if err := server.Set(repo.key("invalid"), "not-json"); err != nil {
		t.Fatal(err)
	}
	server.HSet(repo.key("wrong-type"), "data", "value")

	for id, want := range map[string]int{"": 2, "customer-*": 2, "missing": 0, "invalid": 0, "wrong-type": 0} {
		rows, err := repo.List(ctx, id)
		if err != nil || len(rows) != want {
			t.Errorf("List(%q) returned %d rows, error %v, want %d rows", id, len(rows), err, want)
		}
		if want == 0 && (rows == nil) != (id != "missing") {
			t.Errorf("List(%q) did not preserve the empty result shape", id)
		}
	}
}

func TestExistingIDsUsesRequestedKeysAndSkipsMissingOrInvalidRecords(t *testing.T) {
	repo, _, server := newTestRepository(t)
	ctx := context.Background()
	if err := repo.Create(ctx, &models.Instance{ID: "existing"}); err != nil {
		t.Fatalf("create existing instance: %v", err)
	}
	server.Set(repo.key("invalid"), "not-json")

	existing, err := repo.ExistingIDs(ctx, []string{"existing", "missing", "invalid"})
	if err != nil {
		t.Fatalf("ExistingIDs: %v", err)
	}
	if _, ok := existing["existing"]; !ok {
		t.Fatal("existing record was not returned")
	}
	if _, ok := existing["missing"]; ok {
		t.Fatal("missing record was returned")
	}
	if _, ok := existing["invalid"]; ok {
		t.Fatal("invalid record was returned")
	}
}

// TestUpdateOnlyTouchesSaveMediaWhenProvided guards the pointer semantics of SaveMedia.
// The value under test is true on purpose: with false, an update that wrongly forced the
// field would also produce false and the test would pass without detecting anything.
func TestUpdateOnlyTouchesSaveMediaWhenProvided(t *testing.T) {
	repo, _, _ := newTestRepository(t)
	ctx := context.Background()

	enabled, disabled := true, false
	if err := repo.Create(ctx, &models.Instance{ID: "media", SaveMedia: &enabled}); err != nil {
		t.Fatalf("create: %v", err)
	}

	// An update that does not mention SaveMedia must leave it alone.
	updated, err := repo.Update(ctx, "media", &models.Instance{RemoteJID: "123@s.whatsapp.net"})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.SaveMedia == nil {
		t.Fatal("update without SaveMedia cleared the stored value")
	}
	if !*updated.SaveMedia {
		t.Error("update without SaveMedia overwrote the stored value")
	}

	// An explicit false must be persisted, and must survive serialization: with a plain
	// bool on the model, omitempty would drop it and it would read back as absent.
	if _, err := repo.Update(ctx, "media", &models.Instance{SaveMedia: &disabled}); err != nil {
		t.Fatalf("update to false: %v", err)
	}

	stored, err := repo.List(ctx, "media")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(stored) != 1 {
		t.Fatalf("len(list) = %d, want 1", len(stored))
	}
	if stored[0].SaveMedia == nil {
		t.Fatal("explicit false vanished when serializing to Redis")
	}
	if *stored[0].SaveMedia {
		t.Error("explicit false was not persisted")
	}
}

func TestGroupOptionsCannotBeEnabledTogether(t *testing.T) {
	repo, _, _ := newTestRepository(t)
	ctx := context.Background()
	on, off := true, false
	if err := repo.Create(ctx, &models.Instance{ID: "both", GroupsIgnore: &on, GroupsOnly: &on}); !errors.Is(err, ErrGroupOptionsConflict) {
		t.Fatalf("create = %v, want a conflict", err)
	}
	if err := repo.Create(ctx, &models.Instance{ID: "one", GroupsOnly: &on}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Update(ctx, "one", &models.Instance{GroupsIgnore: &on}); !errors.Is(err, ErrGroupOptionsConflict) {
		t.Fatalf("partial update = %v, want a conflict", err)
	}
	stored, err := repo.List(ctx, "one")
	if err != nil || len(stored) != 1 || stored[0].GroupsIgnore != nil || !*stored[0].GroupsOnly {
		t.Fatalf("a refused update changed the instance: %+v %v", stored, err)
	}
	updated, err := repo.Update(ctx, "one", &models.Instance{GroupsIgnore: &on, GroupsOnly: &off})
	if err != nil || !*updated.GroupsIgnore || *updated.GroupsOnly {
		t.Fatalf("swap = %+v %v", updated, err)
	}
}

func TestUpdateOnlyTouchesGroupsOnlyWhenProvided(t *testing.T) {
	repo, _, _ := newTestRepository(t)
	ctx := context.Background()
	enabled, disabled := true, false
	if err := repo.Create(ctx, &models.Instance{ID: "groups"}); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		update models.Instance
		want   bool
	}{
		{models.Instance{GroupsOnly: &enabled}, true},
		{models.Instance{GroupsIgnore: &disabled}, true},
		{models.Instance{GroupsOnly: &disabled}, false},
	} {
		if _, err := repo.Update(ctx, "groups", &step.update); err != nil {
			t.Fatal(err)
		}
		stored, err := repo.List(ctx, "groups")
		if err != nil || len(stored) != 1 {
			t.Fatalf("list: %v %v", stored, err)
		}
		if got := stored[0].GroupsOnly; got == nil || *got != step.want {
			t.Fatalf("groupsOnly = %v, want %v", got, step.want)
		}
	}
}

// TestUpdateReplacesWebhookHeadersWhenProvided guards the full-set semantics of
// the headers map: supplying headers replaces the stored set (so an empty map
// clears them) and omitting the field keeps whatever was stored.
func TestUpdateReplacesWebhookHeadersWhenProvided(t *testing.T) {
	repo, _, _ := newTestRepository(t)
	ctx := context.Background()

	if err := repo.Create(ctx, &models.Instance{
		ID:      "hooks",
		Webhook: models.InstanceWebhook{Headers: map[string]string{"X-Keep": "1", "X-Drop": "2"}},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}

	updated, err := repo.Update(ctx, "hooks", &models.Instance{
		Webhook: models.InstanceWebhook{Headers: map[string]string{"X-Keep": "3"}},
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if len(updated.Webhook.Headers) != 1 || updated.Webhook.Headers["X-Keep"] != "3" {
		t.Fatalf("headers must be replaced, not merged: %#v", updated.Webhook.Headers)
	}

	// An update that does not mention headers keeps the stored set.
	updated, err = repo.Update(ctx, "hooks", &models.Instance{RemoteJID: "123@s.whatsapp.net"})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.Webhook.Headers["X-Keep"] != "3" {
		t.Fatalf("update without headers dropped the stored set: %#v", updated.Webhook.Headers)
	}

	// An empty map clears them.
	updated, err = repo.Update(ctx, "hooks", &models.Instance{
		Webhook: models.InstanceWebhook{Headers: map[string]string{}},
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if len(updated.Webhook.Headers) != 0 {
		t.Fatalf("an empty map must clear the stored headers: %#v", updated.Webhook.Headers)
	}
}

// TestUpdateOnlyTouchesBase64WhenProvided guards the pointer semantics of
// webhook.base64, the same failure mode as SaveMedia.
func TestUpdateOnlyTouchesBase64WhenProvided(t *testing.T) {
	repo, _, _ := newTestRepository(t)
	ctx := context.Background()

	enabled := true
	if err := repo.Create(ctx, &models.Instance{
		ID:      "b64",
		Webhook: models.InstanceWebhook{Base64: &enabled},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}

	// An update that does not mention base64 must leave it alone.
	updated, err := repo.Update(ctx, "b64", &models.Instance{RemoteJID: "123@s.whatsapp.net"})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.Webhook.Base64 == nil || !*updated.Webhook.Base64 {
		t.Fatalf("update without base64 reset the stored value: %v", updated.Webhook.Base64)
	}

	// An explicit false must persist.
	disabled := false
	updated, err = repo.Update(ctx, "b64", &models.Instance{
		Webhook: models.InstanceWebhook{Base64: &disabled},
	})
	if err != nil {
		t.Fatalf("update to false: %v", err)
	}
	if updated.Webhook.Base64 == nil || *updated.Webhook.Base64 {
		t.Fatalf("explicit false was not persisted: %v", updated.Webhook.Base64)
	}
}

// betweenReadAndWriteHook runs before each write of Update, after its read.
type betweenReadAndWriteHook struct {
	deleteBeforeConditionalSetHook
	run func()
}

func (h betweenReadAndWriteHook) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	h.run()
	return ctx, nil
}

func TestUpdateStartsOverWhenAnotherClientWrites(t *testing.T) {
	ctx, on := context.Background(), true
	for _, tc := range []struct {
		name   string
		update models.Instance
		want   error
	}{
		{"opposite group option", models.Instance{GroupsIgnore: &on}, ErrGroupOptionsConflict},
		{"independent field", models.Instance{RemoteJID: "5511@s.whatsapp.net"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, client, server := newTestRepository(t)
			if err := repo.Create(ctx, &models.Instance{ID: "i"}); err != nil {
				t.Fatal(err)
			}
			server.SetTTL("instance_i", time.Hour)
			otherClient := redis.NewClient(&redis.Options{Addr: server.Addr()})
			defer otherClient.Close()
			written := false
			client.AddHook(betweenReadAndWriteHook{run: func() {
				if written {
					return
				}
				written = true
				if _, err := NewRedis(otherClient).Update(ctx, "i", &models.Instance{GroupsOnly: &on}); err != nil {
					t.Errorf("other client: %v", err)
				}
			}})
			if _, err := repo.Update(ctx, "i", &tc.update); !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
			stored, err := repo.List(ctx, "i")
			if err != nil || len(stored) != 1 {
				t.Fatal(stored, err)
			}
			if got := stored[0]; got.GroupsOnly == nil || !*got.GroupsOnly || got.GroupsIgnore != nil || got.RemoteJID != tc.update.RemoteJID {
				t.Fatalf("stored %+v", got)
			}
			if server.TTL("instance_i") != time.Hour {
				t.Fatal("the TTL was lost")
			}
		})
	}
}

func TestUpdateGivesUpWithoutSaving(t *testing.T) {
	repo, client, server := newTestRepository(t)
	ctx, on := context.Background(), true
	if err := repo.Create(ctx, &models.Instance{ID: "i"}); err != nil {
		t.Fatal(err)
	}
	client.AddHook(betweenReadAndWriteHook{run: func() { _ = server.Set("instance_i", `{"id":"i","remoteJID":"other"}`) }})
	if _, err := repo.Update(ctx, "i", &models.Instance{GroupsOnly: &on}); !errors.Is(err, ErrUpdateConflict) {
		t.Fatalf("error = %v, want ErrUpdateConflict", err)
	}
	if raw, _ := server.Get("instance_i"); strings.Contains(raw, "groupsOnly") {
		t.Fatalf("saved %s", raw)
	}
}

func TestSimultaneousUpdatesAreAllKept(t *testing.T) {
	repo, _, _ := newTestRepository(t)
	ctx, on, msg := context.Background(), true, "busy"
	if err := repo.Create(ctx, &models.Instance{ID: "i"}); err != nil {
		t.Fatal(err)
	}
	updates := []models.Instance{
		{GroupsOnly: &on}, {RemoteJID: "5511@s.whatsapp.net"}, {MsgCall: &msg}, {RejectCall: &on}, {AlwaysOnline: &on},
		{ReadMessages: &on}, {SaveMedia: &on}, {Webhook: models.InstanceWebhook{Url: "https://w.example"}},
	}
	errs := make(chan error, len(updates))
	for i := range updates {
		go func() {
			_, err := repo.Update(ctx, "i", &updates[i])
			errs <- err
		}()
	}
	for range updates {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	stored, err := repo.List(ctx, "i")
	if err != nil || len(stored) != 1 {
		t.Fatal(stored, err)
	}
	if got := stored[0]; got.GroupsOnly == nil || got.RemoteJID == "" || got.MsgCall == nil || got.RejectCall == nil ||
		got.AlwaysOnline == nil || got.ReadMessages == nil || got.SaveMedia == nil || got.Webhook.Url == "" {
		t.Fatalf("an update was lost: %+v", got)
	}
}
