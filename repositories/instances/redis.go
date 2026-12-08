package instances

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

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
var ErrPhoneNumberInUse = errors.New("cloud phone number is already linked to another instance")

type RedisInstance struct {
	db *redis.Client
}

func (s *RedisInstance) key(id string) string {
	return fmt.Sprintf("instance_%s", id)
}

// phoneKey maps a Cloud API phone_number_id to its instance so Meta webhooks can be routed.
// It must not start with "instance_", which List scans.
func (s *RedisInstance) phoneKey(phoneNumberID string) string {
	return fmt.Sprintf("cloud_phone_%s", phoneNumberID)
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

	data, err := json.Marshal(instance)
	if err != nil {
		return err
	}

	phoneKey := ""
	if instance.IsCloud() && instance.Cloud != nil {
		phoneKey = s.phoneKey(instance.Cloud.PhoneNumberID)
		claimed, err := s.db.SetNX(ctx, phoneKey, instance.ID, 0).Result()
		if err != nil {
			return err
		}
		if !claimed {
			return ErrPhoneNumberInUse
		}
	}

	created, err := s.db.SetNX(ctx, s.key(instance.ID), data, 0).Result()
	if err == nil && !created {
		err = ErrorAlreadyExists
	}
	if err != nil && phoneKey != "" {
		s.db.Del(ctx, phoneKey)
	}
	return err
}

// FindByPhoneNumberID returns the cloud instance linked to a Cloud API phone_number_id.
func (s *RedisInstance) FindByPhoneNumberID(ctx context.Context, phoneNumberID string) (*models.Instance, error) {
	id, err := s.db.Get(ctx, s.phoneKey(phoneNumberID)).Result()
	if errors.Is(err, redis.Nil) {
		return nil, ErrorNotFound
	}
	if err != nil {
		return nil, err
	}
	result, err := s.List(ctx, id)
	if err != nil {
		return nil, err
	}
	if len(result) == 0 {
		return nil, ErrorNotFound
	}
	return &result[0], nil
}

func (s *RedisInstance) Update(ctx context.Context, id string, toUpdate *models.Instance) (*models.Instance, error) {
	if id == "" {
		return nil, ErrInstanceIDEmpty
	}

	result, err := s.List(ctx, id)
	if err != nil {
		return nil, err
	}

	if len(result) <= 0 {
		return nil, ErrorNotFound
	}

	oldInstance := result[0]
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

	data, err := json.Marshal(oldInstance)
	if err != nil {
		return nil, err
	}

	err = s.db.SetArgs(ctx, s.key(id), data, redis.SetArgs{
		Mode:    "XX",
		KeepTTL: true,
	}).Err()
	if errors.Is(err, redis.Nil) {
		return nil, ErrorNotFound
	}
	if err != nil {
		return nil, err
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

	existing, err := s.List(ctx, id)
	if err != nil {
		return err
	}

	deleted, err := s.db.Del(ctx, s.key(id)).Result()
	if err != nil {
		return err
	}
	if deleted == 0 {
		return ErrorNotFound
	}

	if len(existing) > 0 && existing[0].IsCloud() && existing[0].Cloud != nil {
		phoneKey := s.phoneKey(existing[0].Cloud.PhoneNumberID)
		// Only release the number if it still points to this instance.
		if owner, err := s.db.Get(ctx, phoneKey).Result(); err == nil && owner == id {
			s.db.Del(ctx, phoneKey)
		}
	}
	return nil
}
