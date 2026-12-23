package whatsmiau

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"testing"

	"github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"google.golang.org/protobuf/proto"
)

const day = uint32(86400)

var (
	timerGroup   = types.NewJID("120363000000000001", types.GroupServer)
	otherGroup   = types.NewJID("120363000000000003", types.GroupServer)
	timerUser    = types.NewJID("5511999999999", types.DefaultUserServer)
	timerChannel = types.NewJID("120363000000000002", types.NewsletterServer)
)

// fakeChat answers with the timer of each group, like the group cache of
// whatsmeow, and records what was sent.
type fakeChat struct {
	timers  map[types.JID]uint32
	err     error
	lookups []types.JID

	sent   []*waE2E.Message
	sentTo []types.JID
	extras int
}

func (f *fakeChat) GetGroupDisappearingTimer(_ context.Context, jid types.JID) (uint32, error) {
	f.lookups = append(f.lookups, jid)
	return f.timers[jid], f.err
}

func (f *fakeChat) SendMessage(_ context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	f.sent = append(f.sent, message)
	f.sentTo = append(f.sentTo, to)
	f.extras += len(extra)
	return whatsmeow.SendResponse{ID: "SENT"}, nil
}

// contentTypes holds one message of each type the API sends to a chat, with a
// getter for the ContextInfo the receiving client reads the timer from.
var contentTypes = []struct {
	name    string
	message func() *waE2E.Message
	context func(*waE2E.Message) *waE2E.ContextInfo
}{
	{"text", func() *waE2E.Message { return &waE2E.Message{Conversation: proto.String("hi")} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetExtendedTextMessage().GetContextInfo() }},
	{"text with link preview", func() *waE2E.Message {
		return &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("https://example.com"), MatchedText: proto.String("https://example.com")}}
	}, func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetExtendedTextMessage().GetContextInfo() }},
	{"image", func() *waE2E.Message { return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetImageMessage().GetContextInfo() }},
	{"video", func() *waE2E.Message { return &waE2E.Message{VideoMessage: &waE2E.VideoMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetVideoMessage().GetContextInfo() }},
	{"video note", func() *waE2E.Message { return &waE2E.Message{PtvMessage: &waE2E.VideoMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetPtvMessage().GetContextInfo() }},
	{"audio", func() *waE2E.Message { return &waE2E.Message{AudioMessage: &waE2E.AudioMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetAudioMessage().GetContextInfo() }},
	{"document", func() *waE2E.Message { return &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetDocumentMessage().GetContextInfo() }},
	{"sticker", func() *waE2E.Message { return &waE2E.Message{StickerMessage: &waE2E.StickerMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetStickerMessage().GetContextInfo() }},
	{"location", func() *waE2E.Message { return &waE2E.Message{LocationMessage: &waE2E.LocationMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetLocationMessage().GetContextInfo() }},
	{"contact", func() *waE2E.Message { return &waE2E.Message{ContactMessage: &waE2E.ContactMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetContactMessage().GetContextInfo() }},
	{"contacts", func() *waE2E.Message {
		return &waE2E.Message{ContactsArrayMessage: &waE2E.ContactsArrayMessage{Contacts: []*waE2E.ContactMessage{{}, {}}}}
	}, func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetContactsArrayMessage().GetContextInfo() }},
	{"poll", func() *waE2E.Message {
		return &waE2E.Message{
			PollCreationMessage: &waE2E.PollCreationMessage{Name: proto.String("?")},
			MessageContextInfo:  &waE2E.MessageContextInfo{MessageSecret: []byte{1}},
		}
	}, func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetPollCreationMessage().GetContextInfo() }},
	{"list", func() *waE2E.Message {
		return &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ListMessage: &waE2E.ListMessage{}}}}
	}, func(m *waE2E.Message) *waE2E.ContextInfo {
		return m.GetDocumentWithCaptionMessage().GetMessage().GetListMessage().GetContextInfo()
	}},
	{"buttons", func() *waE2E.Message {
		return &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{}}}}
	}, func(m *waE2E.Message) *waE2E.ContextInfo {
		return m.GetDocumentWithCaptionMessage().GetMessage().GetButtonsMessage().GetContextInfo()
	}},
	{"url buttons and pix", func() *waE2E.Message { return &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetInteractiveMessage().GetContextInfo() }},
}

func TestStampExpirationMarksEveryContentType(t *testing.T) {
	for _, tc := range contentTypes {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.message()
			stampExpiration(msg, day)
			if got := tc.context(msg).GetExpiration(); got != day {
				t.Fatalf("expiration = %d, want %d", got, day)
			}
		})
	}
}

func TestStampExpirationWithoutTimerChangesNothing(t *testing.T) {
	for _, tc := range contentTypes {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.message()
			stampExpiration(msg, 0)
			if !proto.Equal(msg, tc.message()) {
				t.Fatalf("message changed without a timer: %v", msg)
			}
		})
	}
}

func TestStampExpirationTurnsPlainTextIntoExtendedText(t *testing.T) {
	msg := &waE2E.Message{Conversation: proto.String("hello")}
	stampExpiration(msg, day)

	if msg.Conversation != nil {
		t.Fatalf("plain text has no ContextInfo, expected it to be converted, got %v", msg)
	}
	if got := msg.GetExtendedTextMessage().GetText(); got != "hello" {
		t.Fatalf("text = %q, want %q", got, "hello")
	}
}

func TestStampExpirationKeepsQuoteAndMentions(t *testing.T) {
	quote := &Quote{MessageID: "ABC123", Message: "original"}
	msg := buildSendTextMessage(&SendText{Text: "reply", Quote: quote}, []string{timerUser.String()}, true)
	stampExpiration(msg, day)

	ci := msg.GetExtendedTextMessage().GetContextInfo()
	if ci.GetExpiration() != day {
		t.Fatalf("expiration = %d, want %d", ci.GetExpiration(), day)
	}
	if ci.GetStanzaID() != "ABC123" || ci.GetQuotedMessage().GetConversation() != "original" {
		t.Fatalf("quote was lost: %v", ci)
	}
	if len(ci.GetMentionedJID()) != 1 || ci.GetNonJIDMentions() != 1 {
		t.Fatalf("mentions were lost: %v", ci)
	}
}

func TestStampExpirationLeavesThePollSecretAlone(t *testing.T) {
	msg := &waE2E.Message{
		PollCreationMessage: &waE2E.PollCreationMessage{Name: proto.String("?")},
		MessageContextInfo:  &waE2E.MessageContextInfo{MessageSecret: []byte{1, 2, 3}},
	}
	want := proto.Clone(msg.MessageContextInfo)
	stampExpiration(msg, day)

	if !proto.Equal(msg.MessageContextInfo, want) {
		t.Fatalf("MessageContextInfo changed: %v", msg.MessageContextInfo)
	}
}

// Reactions, edits and revokes carry no ContextInfo: they follow the message
// they refer to.
func TestStampExpirationSkipsMessagesWithoutContextInfo(t *testing.T) {
	key := &waCommon.MessageKey{RemoteJID: proto.String(timerGroup.String()), FromMe: proto.Bool(true), ID: proto.String("ABC123")}
	cases := map[string]*waE2E.Message{
		"reaction": {ReactionMessage: &waE2E.ReactionMessage{Key: key, Text: proto.String("👍")}},
		"revoke":   {ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: key}},
		"edit": {EditedMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
			Key:           key,
			EditedMessage: &waE2E.Message{Conversation: proto.String("edited")},
		}}}},
	}
	for name, msg := range cases {
		t.Run(name, func(t *testing.T) {
			want := proto.Clone(msg)
			stampExpiration(msg, day)
			if !proto.Equal(msg, want) {
				t.Fatalf("message changed: %v", msg)
			}
		})
	}
}

func TestSendChatMessageMarksMessagesToGroupsWithTimer(t *testing.T) {
	client := &fakeChat{timers: map[types.JID]uint32{timerGroup: day}}
	extra := whatsmeow.SendRequestExtra{ID: "CUSTOM"}

	res, err := sendChatMessage(context.Background(), client, timerGroup, &waE2E.Message{Conversation: proto.String("offer")}, extra)
	if err != nil || res.ID != "SENT" {
		t.Fatalf("unexpected result: %v, %v", res, err)
	}
	if len(client.sent) != 1 || client.sentTo[0] != timerGroup || client.extras != 1 {
		t.Fatalf("message was not sent as given: to=%v extras=%d", client.sentTo, client.extras)
	}
	ext := client.sent[0].GetExtendedTextMessage()
	if ext.GetText() != "offer" || ext.GetContextInfo().GetExpiration() != day {
		t.Fatalf("expected the text marked to disappear in %d seconds, got %v", day, client.sent[0])
	}
}

func TestSendChatMessageUsesTheTimerOfEachGroup(t *testing.T) {
	client := &fakeChat{timers: map[types.JID]uint32{timerGroup: day, otherGroup: 7 * day}}

	for _, to := range []types.JID{timerGroup, otherGroup, timerGroup} {
		if _, err := sendChatMessage(context.Background(), client, to, &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}}); err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range []uint32{day, 7 * day, day} {
		if got := client.sent[i].GetImageMessage().GetContextInfo().GetExpiration(); got != want {
			t.Fatalf("message %d: expiration = %d, want %d", i, got, want)
		}
	}
	// The timer is read on every send, so a change is picked up by the next message.
	if len(client.lookups) != 3 {
		t.Fatalf("expected the timer to be read once per send, got %v", client.lookups)
	}
}

func TestSendChatMessageLeavesOtherChatsAlone(t *testing.T) {
	for name, tc := range map[string]struct {
		to      types.JID
		lookups int
	}{
		"group without timer": {otherGroup, 1},
		"private chat":        {timerUser, 0},
		"channel":             {timerChannel, 0},
		"status":              {types.StatusBroadcastJID, 0},
	} {
		t.Run(name, func(t *testing.T) {
			// A timer under the chat's own JID would be used if the chat were treated as a group.
			client := &fakeChat{timers: map[types.JID]uint32{timerGroup: day, timerUser: day, timerChannel: day, types.StatusBroadcastJID: day}}
			if _, err := sendChatMessage(context.Background(), client, tc.to, &waE2E.Message{Conversation: proto.String("hi")}); err != nil {
				t.Fatal(err)
			}
			if got := client.sent[0]; got.GetConversation() != "hi" || got.ExtendedTextMessage != nil {
				t.Fatalf("message changed: %v", got)
			}
			if len(client.lookups) != tc.lookups {
				t.Fatalf("group timer lookups = %v, want %d", client.lookups, tc.lookups)
			}
		})
	}
}

// Without the timer the message could stay forever in a group that deletes
// its messages. The lookup that failed is the group query the send needs
// anyway, so the send fails with it instead of going out unmarked.
func TestSendChatMessageDoesNotSendWhenTheTimerIsUnknown(t *testing.T) {
	client := &fakeChat{err: whatsmeow.ErrNotInGroup}

	_, err := sendChatMessage(context.Background(), client, timerGroup, &waE2E.Message{Conversation: proto.String("hi")})
	if !errors.Is(err, whatsmeow.ErrNotInGroup) {
		t.Fatalf("expected the lookup error, got %v", err)
	}
	if len(client.sent) != 0 {
		t.Fatalf("a message went out without the timer: %v", client.sent)
	}

	// Chats that are not groups do not depend on the group cache.
	if _, err = sendChatMessage(context.Background(), client, timerUser, &waE2E.Message{Conversation: proto.String("hi")}); err != nil {
		t.Fatalf("a private chat failed on the group lookup: %v", err)
	}
}

// cachedGroupChat reads the timer from a real whatsmeow client that has no
// connection, so an answer can only come from its group cache.
type cachedGroupChat struct {
	*whatsmeow.Client
	sent []*waE2E.Message
}

func (c *cachedGroupChat) SendMessage(_ context.Context, _ types.JID, message *waE2E.Message, _ ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	c.sent = append(c.sent, message)
	return whatsmeow.SendResponse{ID: "SENT"}, nil
}

func TestSendChatMessageReadsTheTimerFromTheWhatsmeowGroupCache(t *testing.T) {
	client := &cachedGroupChat{Client: whatsmeow.NewClient(&store.Device{}, nil)}
	internals := client.DangerousInternals()
	send := func() *waE2E.ContextInfo {
		t.Helper()
		before := len(client.sent)
		if _, err := sendChatMessage(context.Background(), client, timerGroup, &waE2E.Message{Conversation: proto.String("offer")}); err != nil {
			t.Fatal(err)
		}
		if len(client.sent) != before+1 {
			t.Fatal("message was not sent")
		}
		return client.sent[before].GetExtendedTextMessage().GetContextInfo()
	}

	// What GetJoinedGroups, GetGroupInfo and the first send to a group leave in the cache.
	internals.CacheGroupInfo(&types.GroupInfo{
		JID:            timerGroup,
		GroupEphemeral: types.GroupEphemeral{IsEphemeral: true, DisappearingTimer: day},
	}, true)
	if got := send().GetExpiration(); got != day {
		t.Fatalf("expiration = %d, want %d from the group cache", got, day)
	}

	// Someone changes the timer, then turns it off: the notifications update the cache.
	internals.UpdateGroupParticipantCache(&events.GroupInfo{JID: timerGroup, Ephemeral: &types.GroupEphemeral{IsEphemeral: true, DisappearingTimer: 7 * day}})
	if got := send().GetExpiration(); got != 7*day {
		t.Fatalf("expiration = %d after the timer changed, want %d", got, 7*day)
	}
	internals.UpdateGroupParticipantCache(&events.GroupInfo{JID: timerGroup, Ephemeral: &types.GroupEphemeral{IsEphemeral: false}})
	if info := send(); info != nil {
		t.Fatalf("message marked after the timer was turned off: %v", info)
	}

	// A group that is not cached needs the group query, which cannot run here.
	sent := len(client.sent)
	if _, err := sendChatMessage(context.Background(), client, otherGroup, &waE2E.Message{Conversation: proto.String("offer")}); !errors.Is(err, whatsmeow.ErrNotConnected) {
		t.Fatalf("expected the group query to be attempted, got %v", err)
	}
	if len(client.sent) != sent {
		t.Fatal("a message went out to a group whose timer is unknown")
	}
}

func TestContentSendsGoThroughSendChatMessage(t *testing.T) {
	want := map[string]bool{
		"SendText": false, "SendAudio": false, "SendDocument": false, "SendImage": false,
		"SendVideo": false, "SendPtv": false, "SendSticker": false, "SendLocation": false,
		"SendContact": false, "SendPoll": false, "SendList": false, "SendButtons": false,
		"SendURLButtons": false, "SendPixPayment": false,
	}

	for _, file := range []string{"send.go", "send_more.go"} {
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if _, tracked := want[fn.Name.Name]; !tracked {
				continue
			}
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				if call, ok := node.(*ast.CallExpr); ok {
					if name, ok := call.Fun.(*ast.Ident); ok && name.Name == "sendChatMessage" {
						want[fn.Name.Name] = true
					}
				}
				return true
			})
		}
	}

	for name, found := range want {
		if !found {
			t.Errorf("%s does not send through sendChatMessage", name)
		}
	}
}
