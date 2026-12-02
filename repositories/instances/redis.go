package instances

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
	"github.com/verbeux-ai/whatsmiau/interfaces"
	"github.com/verbeux-ai/whatsmiau/models"
	"golang.org/x/net/context"
)

// These verify if RedisInstance follows instances interface pattern
var _ interfaces.InstanceRepository = (*RedisInstance)(nil)
var _ interfaces.InstanceExistenceRepository = (*RedisInstance)(nil)

var ErrorNotFound = errors.New("not found")
var ErrInstanceReplaced = errors.New("instance replaced during update")
var ErrorAlreadyExists = errors.New("instance already exists")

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

	instance.Generation = uuid.NewString()
	data, err := encodeInstance(instance)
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

func (s *RedisInstance) Update(ctx context.Context, id string, toUpdate *models.Instance) (*models.Instance, error) {
	if id == "" {
		return nil, ErrInstanceIDEmpty
	}

	return s.modify(ctx, id, func(oldInstance *models.Instance) error {
		if toUpdate.Generation != "" && toUpdate.Generation != oldInstance.Generation {
			return ErrInstanceReplaced
		}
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

		return nil
	})
}

type storedInstance struct {
	*models.Instance
	Generation string `json:"_generation,omitempty"`
}

func encodeInstance(i *models.Instance) ([]byte, error) {
	return json.Marshal(storedInstance{i, i.Generation})
}

func decodeInstance(raw string) (*models.Instance, error) {
	stored := storedInstance{Instance: &models.Instance{}}
	if err := json.Unmarshal([]byte(raw), &stored); err != nil {
		return nil, err
	}
	stored.Instance.Generation = stored.Generation
	return stored.Instance, nil
}

func (s *RedisInstance) Exact(ctx context.Context, id string) (*models.Instance, error) {
	raw, err := s.db.Get(ctx, s.key(id)).Result()
	if err == redis.Nil {
		return nil, ErrorNotFound
	}
	if err != nil {
		return nil, err
	}
	i, err := decodeInstance(raw)
	if err != nil {
		return nil, err
	}
	if id == "" || i.ID != id {
		return nil, errors.New("instance storage identity mismatch")
	}
	return i, nil
}

// Every writer watches the original record, including settings writers. A stale
// settings request must never restore an older device or overwrite a recreation.
func (s *RedisInstance) modify(ctx context.Context, id string, apply func(*models.Instance) error) (*models.Instance, error) {
	key := s.key(id)
	var updated *models.Instance
	var original string
	for attempt := 0; attempt < 8; attempt++ {
		err := s.db.Watch(ctx, func(tx *redis.Tx) error {
			raw, err := tx.Get(ctx, key).Result()
			if err == redis.Nil {
				return ErrorNotFound
			}
			if err != nil {
				return err
			}
			i, err := decodeInstance(raw)
			if err != nil {
				return err
			}
			if id == "" || i.ID != id {
				return errors.New("instance storage identity mismatch")
			}
			if attempt == 0 {
				original = i.Generation
			} else if i.Generation != original {
				return ErrInstanceReplaced
			}
			if err = apply(i); err != nil {
				return err
			}
			next, err := encodeInstance(i)
			if err != nil {
				return err
			}
			_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
				pipe.SetArgs(ctx, key, next, redis.SetArgs{Mode: "XX", KeepTTL: true})
				return nil
			})
			updated = i
			return err
		}, key)
		if err == nil {
			return updated, nil
		}
		if err != redis.TxFailedErr {
			return nil, err
		}
	}
	return nil, redis.TxFailedErr
}

func (s *RedisInstance) Versioned(ctx context.Context, id string) (*models.Instance, error) {
	i, err := s.Exact(ctx, id)
	if err != nil || i.Generation != "" {
		return i, err
	}
	return s.modify(ctx, id, func(i *models.Instance) error {
		if i.Generation == "" {
			i.Generation = uuid.NewString()
		}
		return nil
	})
}

func (s *RedisInstance) SetDevice(ctx context.Context, id, generation, previous, next string) error {
	_, err := s.modify(ctx, id, func(i *models.Instance) error {
		if generation == "" || i.Generation != generation || (i.RemoteJID != previous && i.RemoteJID != next) {
			return errors.New("device assignment changed")
		}
		i.RemoteJID = next
		return nil
	})
	return err
}

func (s *RedisInstance) List(ctx context.Context, id string) ([]models.Instance, error) {
	var rawVals []any
	var keys []string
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
		keys = []string{s.key(id)}
	} else {
		pattern := s.key(id)
		if id == "" {
			pattern += "*"
		}

		var cursor uint64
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
	for n, raw := range rawVals {
		if raw == nil {
			continue
		}
		strVal, ok := raw.(string)
		if !ok {
			continue
		}
		inst, err := decodeInstance(strVal)
		if err != nil || inst.ID == "" || s.key(inst.ID) != keys[n] {
			continue
		}
		instances = append(instances, *inst)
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

// DeleteVersion fences explicit deletion and the cleanup of an unpaired failed creation.
func (s *RedisInstance) DeleteVersion(ctx context.Context, id, generation string, requireUnpaired bool) error {
	key := s.key(id)
	return s.db.Watch(ctx, func(tx *redis.Tx) error {
		raw, err := tx.Get(ctx, key).Result()
		if err != nil {
			return err
		}
		i, err := decodeInstance(raw)
		if err != nil {
			return err
		}
		if i.ID != id || generation == "" || i.Generation != generation || (requireUnpaired && i.RemoteJID != "") {
			return errors.New("instance changed during creation")
		}
		_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error { pipe.Del(ctx, key); return nil })
		return err
	}, key)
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
