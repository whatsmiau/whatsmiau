package whatsmiau

import (
	"context"
	"crypto/rand"
	"sync"
	"testing"

	"github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/polymorfa/hypermeow/util/gcmutil"
	"github.com/polymorfa/hypermeow/util/hkdfutil"
	"github.com/verbeux-ai/whatsmiau/models"
	"google.golang.org/protobuf/proto"
)

// lateMsgSecretStore holds the original message's secret only once it is released, like a device that
// receives the edit before the message it edits.
type lateMsgSecretStore struct {
	store.NoopStore
	mu       sync.Mutex
	secret   []byte
	sender   types.JID
	released bool
}

func (s *lateMsgSecretStore) GetMessageSecret(context.Context, types.JID, types.JID, types.MessageID) ([]byte, types.JID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.released {
		return nil, types.EmptyJID, nil
	}
	return s.secret, s.sender, nil
}

func (s *lateMsgSecretStore) release() {
	s.mu.Lock()
	s.released = true
	s.mu.Unlock()
}

// encryptMessageEdit builds a SecretEncryptedMessage edit the way WhatsApp does (same key derivation as
// whatsmeow's msgsecret.go for "Message Edit", which uses no additional data).
func encryptMessageEdit(t *testing.T, secret []byte, sender types.JID, origKey *waCommon.MessageKey, edited *waE2E.Message) *waE2E.Message {
	t.Helper()
	senderStr := sender.ToNonAD().String()
	useCase := []byte(origKey.GetID() + senderStr + senderStr + "Message Edit")
	key := hkdfutil.SHA256(secret, nil, useCase, 32)
	plaintext, err := proto.Marshal(&waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		Key:           origKey,
		EditedMessage: edited,
	}})
	if err != nil {
		t.Fatal(err)
	}
	iv := make([]byte, 12)
	if _, err := rand.Read(iv); err != nil {
		t.Fatal(err)
	}
	ciphertext, err := gcmutil.Encrypt(key, iv, plaintext, nil)
	if err != nil {
		t.Fatal(err)
	}
	return &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
		TargetMessageKey: origKey,
		EncPayload:       ciphertext,
		EncIV:            iv,
		SecretEncType:    waE2E.SecretEncryptedMessage_MESSAGE_EDIT.Enum(),
	}}
}

func secretEditHarness(t *testing.T) (*Whatsmiau, *models.Instance, *lateMsgSecretStore, func(retryCount int) *events.Message) {
	t.Helper()
	info := undecryptableGroupEvent().Info
	info.ID = "3EB0SECRETEDIT"
	secrets := &lateMsgSecretStore{secret: make([]byte, 32), sender: info.Sender}
	if _, err := rand.Read(secrets.secret); err != nil {
		t.Fatal(err)
	}
	ownJID := types.NewJID("5511777777777", types.DefaultUserServer)
	device := &store.Device{ID: &ownJID}
	device.SetAllStores(&store.NoopStore{})
	device.MsgSecrets = secrets

	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	service.clients.Store("instance-1", whatsmeow.NewClient(device, nil))
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_EDITED"}}}

	origKey := &waCommon.MessageKey{RemoteJID: proto.String(info.Chat.String()), ID: proto.String("3EB0ORIGINAL"), Participant: proto.String(info.Sender.String())}
	edited := "hello, edited"
	encrypted := encryptMessageEdit(t, secrets.secret, info.Sender, origKey, &waE2E.Message{Conversation: &edited})
	copyOf := func(retryCount int) *events.Message {
		return &events.Message{Info: info, Message: encrypted, RetryCount: retryCount}
	}
	return service, instance, secrets, copyOf
}

func TestRecoveredSecretEditIsEmittedOnceTheOriginalSecretArrives(t *testing.T) {
	service, instance, secrets, copyOf := secretEditHarness(t)
	eventMap := webhookEventMap(instance.Webhook.Events)

	// The first recovered copy arrives before the original message's secret: it cannot be decrypted.
	service.handleMessageEvent("instance-1", instance, copyOf(1), eventMap)
	if got := emittedEvents(service); len(got) != 0 {
		t.Fatalf("emitted %v before the original secret was known, want nothing", got)
	}

	// The secret arrives, then the sender's resend of the same edit: it must still produce the edit.
	secrets.release()
	service.handleMessageEvent("instance-1", instance, copyOf(2), eventMap)
	if got := emittedEvents(service); len(got) != 1 || got[0] != WookMessagesEdited {
		t.Fatalf("emitted %v after the original secret arrived, want [messages.edited]", got)
	}
}

// Guards the test above against a broken encryption helper: with the secret known, the edit decrypts.
func TestSecretEditHarnessDecryptsWhenTheSecretIsKnown(t *testing.T) {
	service, instance, secrets, copyOf := secretEditHarness(t)
	secrets.release()
	service.handleMessageEvent("instance-1", instance, copyOf(1), webhookEventMap(instance.Webhook.Events))
	if got := emittedEvents(service); len(got) != 1 || got[0] != WookMessagesEdited {
		t.Fatalf("emitted %v, want [messages.edited]", got)
	}
}
