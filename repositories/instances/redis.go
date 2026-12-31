package instances

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/verbeux-ai/whatsmiau/interfaces"
	"github.com/verbeux-ai/whatsmiau/models"
	"golang.org/x/net/context"
)

// These verify if RedisInstance follows instances interface pattern
var _ interfaces.InstanceRepository = (*RedisInstance)(nil)
var _ interfaces.InstanceExistenceRepository = (*RedisInstance)(nil)

var ErrorNotFound = errors.New("not found")
var ErrorAlreadyExists = errors.New("instance already exists")

// ErrUpdateConflict means other updates kept changing the instance. Nothing was saved.
var ErrUpdateConflict = errors.New("the instance is being changed by other requests, try again")
var ErrGroupOptionsConflict = errors.New("groupsIgnore cannot be enabled together with groupsOnly or groupsAllow")

type RedisInstance struct {
	db *redis.Client
}

func (s *RedisInstance) key(id string) string {
	return fmt.Sprintf("instance_%s", id)
}

func NewRedis(client *redis.Client) *RedisInstance {
	return &RedisInstance{
		db: client,
	}
}

func (s *RedisInstance) Create(ctx context.Context, instance *models.Instance) error {
	if instance.ID == "" {
		return ErrInstanceIDEmpty
	}
	if instance.GroupOptionsConflict() {
		return ErrGroupOptionsConflict
	}

	data, err := json.Marshal(instance)
	if err != nil {
		return err
	}
	created, err := s.db.SetNX(ctx, s.key(instance.ID), data, 0).Result()
	if err != nil {
		return err
	}
	if !created {
		return ErrorAlreadyExists
	}
	return nil
}

const (
	updateAttempts = 50
	updateMaxDelay = 20 * time.Millisecond
)

func (s *RedisInstance) Update(ctx context.Context, id string, toUpdate *models.Instance) (*models.Instance, error) {
	if id == "" {
		return nil, ErrInstanceIDEmpty
	}

	for range updateAttempts {
		updated, err := s.updateOnce(ctx, id, toUpdate)
		if !errors.Is(err, redis.TxFailedErr) {
			return updated, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(rand.N(updateMaxDelay)):
		}
	}
	return nil, ErrUpdateConflict
}

func (s *RedisInstance) updateOnce(ctx context.Context, id string, toUpdate *models.Instance) (*models.Instance, error) {
	key := s.key(id)
	var updated *models.Instance
	err := s.db.Watch(ctx, func(tx *redis.Tx) error {
		raw, err := tx.Get(ctx, key).Result()
		var serverError redis.Error
		if errors.Is(err, redis.Nil) || (errors.As(err, &serverError) && strings.HasPrefix(serverError.Error(), "WRONGTYPE ")) {
			return ErrorNotFound
		}
		if err != nil {
			return err
		}
		var stored models.Instance
		if err := json.Unmarshal([]byte(raw), &stored); err != nil {
			return ErrorNotFound // List skips unreadable records too
		}
		if updated, err = mergeUpdate(stored, toUpdate); err != nil {
			return err
		}
		data, err := json.Marshal(updated)
		if err != nil {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.SetArgs(ctx, key, data, redis.SetArgs{Mode: "XX", KeepTTL: true})
			return nil
		})
		if errors.Is(err, redis.Nil) {
			return ErrorNotFound
		}
		return err
	}, key)
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func mergeUpdate(oldInstance models.Instance, toUpdate *models.Instance) (*models.Instance, error) {
	if len(toUpdate.RemoteJID) > 0 {
		oldInstance.RemoteJID = toUpdate.RemoteJID
	}
	if toUpdate.Webhook.Enabled != nil {
		oldInstance.Webhook.Enabled = toUpdate.Webhook.Enabled
	}
	if toUpdate.Webhook.Url != "" {
		oldInstance.Webhook.Url = toUpdate.Webhook.Url
	}
	if toUpdate.Webhook.Base64 != nil {
		oldInstance.Webhook.Base64 = toUpdate.Webhook.Base64
	}
	if toUpdate.Webhook.Headers != nil {
		oldInstance.Webhook.Headers = toUpdate.Webhook.Headers
	}
	if toUpdate.Webhook.Events != nil {
		oldInstance.Webhook.Events = toUpdate.Webhook.Events
	}

	if toUpdate.GroupsIgnore != nil {
		oldInstance.GroupsIgnore = toUpdate.GroupsIgnore
	}

	if toUpdate.GroupsOnly != nil {
		oldInstance.GroupsOnly = toUpdate.GroupsOnly
	}

	if toUpdate.GroupsAllow != nil {
		oldInstance.GroupsAllow = toUpdate.GroupsAllow
	}

	// Checked on the merged value: a partial update may bring only one of them.
	if (toUpdate.GroupsIgnore != nil || toUpdate.GroupsOnly != nil || toUpdate.GroupsAllow != nil) && oldInstance.GroupOptionsConflict() {
		return nil, ErrGroupOptionsConflict
	}

	if toUpdate.SaveMedia != nil {
		oldInstance.SaveMedia = toUpdate.SaveMedia
	}

	if toUpdate.ReadMessages != nil {
		oldInstance.ReadMessages = toUpdate.ReadMessages
	}

	if toUpdate.AlwaysOnline != nil {
		oldInstance.AlwaysOnline = toUpdate.AlwaysOnline
	}

	if toUpdate.MsgCall != nil {
		oldInstance.MsgCall = toUpdate.MsgCall
	}

	if toUpdate.RejectCall != nil {
		oldInstance.RejectCall = toUpdate.RejectCall
	}

	if toUpdate.ProxyHost != "" {
		oldInstance.InstanceProxy = toUpdate.InstanceProxy
	}

	if toUpdate.ProxyHost == "" {
		if toUpdate.ProxyPort != "" {
			oldInstance.ProxyPort = toUpdate.ProxyPort
		}
		if toUpdate.ProxyProtocol != "" {
			oldInstance.ProxyProtocol = toUpdate.ProxyProtocol
		}
		if toUpdate.ProxyUsername != "" {
			oldInstance.ProxyUsername = toUpdate.ProxyUsername
		}
		if toUpdate.ProxyPassword != "" {
			oldInstance.ProxyPassword = toUpdate.ProxyPassword
		}
	}

	return &oldInstance, nil
}

func (s *RedisInstance) List(ctx context.Context, id string) ([]models.Instance, error) {
	var rawVals []any
	if id != "" && !strings.ContainsAny(id, `*?[]\`) {
		value, err := s.db.Get(ctx, s.key(id)).Result()
		var serverError redis.Error
		switch {
		case errors.Is(err, redis.Nil):
			return []models.Instance{}, nil
		case errors.As(err, &serverError) && strings.HasPrefix(serverError.Error(), "WRONGTYPE "):
			// MGET skips keys that contain a different Redis data type.
			return nil, nil
		case err != nil:
			return nil, err
		}
		rawVals = []any{value}
	} else {
		pattern := s.key(id)
		if id == "" {
			pattern += "*"
		}

		var cursor uint64
		var keys []string
		for {
			batch, newCursor, err := s.db.Scan(ctx, cursor, pattern, 100).Result()
			if err != nil {
				return nil, err
			}
			keys = append(keys, batch...)
			cursor = newCursor
			if cursor == 0 {
				break
			}
		}
		if len(keys) == 0 {
			return []models.Instance{}, nil
		}

		var err error
		rawVals, err = s.db.MGet(ctx, keys...).Result()
		if err != nil {
			return nil, err
		}
	}

	var instances []models.Instance
	for _, raw := range rawVals {
		if raw == nil {
			continue
		}
		strVal, ok := raw.(string)
		if !ok {
			continue
		}
		var inst models.Instance
		if err := json.Unmarshal([]byte(strVal), &inst); err != nil {
			continue
		}
		instances = append(instances, inst)
	}

	return instances, nil
}

func (s *RedisInstance) ExistingIDs(ctx context.Context, ids []string) (map[string]struct{}, error) {
	existing := make(map[string]struct{}, len(ids))
	if len(ids) == 0 {
		return existing, nil
	}

	keys := make([]string, len(ids))
	for index, id := range ids {
		keys[index] = s.key(id)
	}

	values, err := s.db.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}

	for index, value := range values {
		if value == nil {
			continue
		}
		raw, ok := value.(string)
		if !ok {
			continue
		}
		var instance models.Instance
		if err := json.Unmarshal([]byte(raw), &instance); err != nil {
			continue
		}
		existing[ids[index]] = struct{}{}
	}

	return existing, nil
}

func (s *RedisInstance) Delete(ctx context.Context, id string) error {
	if id == "" {
		return ErrInstanceIDEmpty
	}

	deleted, err := s.db.Del(ctx, s.key(id)).Result()
	if err != nil {
		return err
	}
	if deleted == 0 {
		return ErrorNotFound
	}
	return nil
}
