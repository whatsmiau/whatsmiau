package whatsmiau

import (
	"context"
	"fmt"

	"github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Disappearing messages are enforced by the receiving clients, and only for the
// messages that carry the chat timer in ContextInfo.Expiration. The server does
// not add it: the sender has to. The official apps do it on every message, so a
// message sent without it to a group that has the timer on never disappears.

type chatMessageSender interface {
	GetGroupDisappearingTimer(ctx context.Context, jid types.JID) (uint32, error)
	SendMessage(ctx context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
}

// sendChatMessage sends a chat message, marked as disappearing when it goes to
// a group that has the timer on.
//
// The timer comes from the group cache whatsmeow keeps for sending: it is
// filled with the members and follows the group notifications, so reading it
// costs no query of its own. A group that is not cached yet is queried here
// instead of inside SendMessage, once. If that query fails the message is not
// sent, as it would not be without the members.
func sendChatMessage(ctx context.Context, client chatMessageSender, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	if to.Server == types.GroupServer {
		seconds, err := client.GetGroupDisappearingTimer(ctx, to)
		if err != nil {
			return whatsmeow.SendResponse{}, fmt.Errorf("failed to get the group disappearing timer: %w", err)
		}
		stampExpiration(message, seconds)
	}
	return client.SendMessage(ctx, to, message, extra...)
}

var (
	futureProofMessageName = (&waE2E.FutureProofMessage{}).ProtoReflect().Descriptor().FullName()
	contextInfoName        = (&waE2E.ContextInfo{}).ProtoReflect().Descriptor().FullName()
)

// stampExpiration marks a message as disappearing after the given seconds.
//
// Every content type keeps the timer in its own ContextInfo, so the field is
// looked up instead of listing the types. Types without a ContextInfo are left
// alone: reactions, edits, revokes and poll votes follow the message they
// refer to.
func stampExpiration(message *waE2E.Message, seconds uint32) {
	if message == nil || seconds == 0 {
		return
	}
	// Plain text has no ContextInfo: the extended form renders the same.
	if message.Conversation != nil {
		message.ExtendedTextMessage = &waE2E.ExtendedTextMessage{Text: message.Conversation}
		message.Conversation = nil
	}

	message.ProtoReflect().Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Message() == nil || field.IsList() || field.IsMap() {
			return true
		}
		content := value.Message()
		// Wrappers (document with caption, view once) hold the real message.
		if field.Message().FullName() == futureProofMessageName {
			if wrapped, ok := content.Interface().(*waE2E.FutureProofMessage); ok {
				stampExpiration(wrapped.GetMessage(), seconds)
			}
			return true
		}
		contextField := field.Message().Fields().ByName("contextInfo")
		if contextField == nil || contextField.Message() == nil || contextField.Message().FullName() != contextInfoName {
			return true
		}
		if info, ok := content.Mutable(contextField).Message().Interface().(*waE2E.ContextInfo); ok {
			info.Expiration = proto.Uint32(seconds)
		}
		return true
	})
}
