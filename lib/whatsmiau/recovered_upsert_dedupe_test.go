package whatsmiau

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/verbeux-ai/whatsmiau/models"
	"google.golang.org/protobuf/proto"
)

func emittedMessages(service *Whatsmiau) []*WookMessageData {
	var got []*WookMessageData
	for {
		select {
		case emitted := <-service.emitter:
			if data, ok := emitted.data.(*WookEvent[WookMessageData]); ok {
				got = append(got, data.Data)
			}
		case <-time.After(50 * time.Millisecond):
			return got
		}
	}
}

// A recovered vote can arrive before the poll it votes on: it cannot be decrypted yet, so the sender's
// resend that arrives after the poll must still be delivered with the selected option.
func TestRecoveredPollVoteIsDeliveredAgainOnceThePollArrives(t *testing.T) {
	useWebhookTestRedis(t)
	ownJID := types.NewJID("5511777777777", types.DefaultUserServer)
	chat := types.NewJID("120363000000000077", types.GroupServer)
	secrets := &lateMsgSecretStore{secret: make([]byte, 32), sender: ownJID}
	if _, err := rand.Read(secrets.secret); err != nil {
		t.Fatal(err)
	}
	device := &store.Device{ID: &ownJID}
	device.SetAllStores(&store.NoopStore{})
	device.MsgSecrets = secrets
	client := whatsmeow.NewClient(device, nil)

	service := undecryptableTestService()
	service.emitter = make(chan emitter, 8)
	service.clients.Store("instance-1", client)
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}
	eventMap := webhookEventMap(instance.Webhook.Events)

	ownSource := types.MessageSource{Chat: chat, Sender: ownJID, IsFromMe: true, IsGroup: true}
	pollInfo := types.MessageInfo{MessageSource: ownSource, ID: "3EB0POLL", Timestamp: time.Unix(1764720000, 0)}
	optionB := sha256.Sum256([]byte("B"))
	secrets.release()
	update, err := client.EncryptPollVote(context.Background(), &pollInfo, &waE2E.PollVoteMessage{SelectedOptions: [][]byte{optionB[:]}})
	if err != nil {
		t.Fatal(err)
	}
	secrets.mu.Lock()
	secrets.released = false
	secrets.mu.Unlock()
	vote := func(retryCount int) *events.Message {
		return (&events.Message{
			Info:       types.MessageInfo{MessageSource: ownSource, ID: "3EB0VOTE", Timestamp: time.Unix(1764720060, 0)},
			RawMessage: &waE2E.Message{PollUpdateMessage: update},
			RetryCount: retryCount,
		}).UnwrapRaw()
	}

	// 1. The recovered vote arrives before the poll: delivered, but without the selected option.
	service.handleMessageEvent("instance-1", instance, vote(1), eventMap)
	// 2. The poll arrives.
	secrets.release()
	poll := (&events.Message{Info: pollInfo, RawMessage: &waE2E.Message{PollCreationMessage: &waE2E.PollCreationMessage{
		Name:    proto.String("Pick one"),
		Options: []*waE2E.PollCreationMessage_Option{{OptionName: proto.String("A")}, {OptionName: proto.String("B")}},
	}}}).UnwrapRaw()
	service.handleMessageEvent("instance-1", instance, poll, eventMap)
	// 3. The sender's resend of the vote arrives and can now be decrypted.
	service.handleMessageEvent("instance-1", instance, vote(2), eventMap)

	var lastVote *WookMessageData
	for _, msg := range emittedMessages(service) {
		if msg.Message != nil && msg.Message.PollUpdateMessage != nil {
			lastVote = msg
		}
	}
	if lastVote == nil {
		t.Fatal("no vote was delivered")
	}
	if got := lastVote.Message.PollUpdateMessage.Vote.SelectedOptions; len(got) != 1 || got[0] != "B" {
		t.Fatalf("last delivered vote has selectedOptions %v, want [B]", got)
	}
}

// The phone's answer carries no stanza tag, so a reaction to this account's status is ignored on that
// copy; the sender's resend, sent as a status frame, must still produce the reaction webhook.
func TestIgnoredRecoveredCopyDoesNotHideAValidResend(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}
	eventMap := webhookEventMap(instance.Webhook.Events)
	reaction := func(stanzaTag string, retryCount int, requestID types.MessageID) *events.Message {
		return (&events.Message{
			Info: types.MessageInfo{
				MessageSource: types.MessageSource{Chat: types.StatusBroadcastJID, Sender: types.NewJID("5511888888888", types.DefaultUserServer)},
				ID:            "3EB0STATUSREACTION",
				Timestamp:     time.Unix(1764720000, 0),
				StanzaTag:     stanzaTag,
			},
			RawMessage: &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{
				Key:  &waCommon.MessageKey{RemoteJID: proto.String(types.StatusBroadcastJID.String()), FromMe: proto.Bool(true), ID: proto.String("3EB0MYSTATUS")},
				Text: proto.String("❤"),
			}},
			RetryCount:           retryCount,
			UnavailableRequestID: requestID,
		}).UnwrapRaw()
	}

	service.handleMessageEvent("instance-1", instance, reaction("", 0, "REQ-1"), eventMap)
	service.handleMessageEvent("instance-1", instance, reaction("status", 1, ""), eventMap)
	if got := emittedMessages(service); len(got) != 1 {
		t.Fatalf("messages.upsert sent %d times, want 1 (the status resend)", len(got))
	}
}

// A recovered copy that fails to convert produces no webhook, so it must not hide the next copy.
func TestRecoveredCopyThatFailsToConvertDoesNotHideTheNextCopy(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}
	eventMap := webhookEventMap(instance.Webhook.Events)

	client, _ := service.clients.Load("instance-1")
	service.clients.Delete("instance-1") // convertEventMessage returns nil without a client
	service.handleMessageEvent("instance-1", instance, recoveredTestMessage(0, "REQ-1"), eventMap)
	service.clients.Store("instance-1", client)
	service.handleMessageEvent("instance-1", instance, recoveredTestMessage(1, ""), eventMap)
	if got := emittedMessages(service); len(got) != 1 {
		t.Fatalf("messages.upsert sent %d times, want 1", len(got))
	}
}
