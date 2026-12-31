package whatsmiau

import (
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/verbeux-ai/whatsmiau/models"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/proto"
)

var unlistedGroup = types.NewJID("120363000000000002", types.GroupServer)

// chatEvents builds, for each type of event, the ones that come from a chat.
var chatEvents = map[string][]func(types.JID) any{
	"Message": {
		func(c types.JID) any { return messageIn(c, &waE2E.Message{Conversation: proto.String("hi")}) },
		func(c types.JID) any {
			return messageIn(c, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: keyIn(c)}})
		},
		func(c types.JID) any {
			return messageIn(c, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: keyIn(c), EditedMessage: &waE2E.Message{Conversation: proto.String("new")}}})
		},
	},
	"UndecryptableMessage": {func(c types.JID) any { return &events.UndecryptableMessage{Info: messageIn(c, nil).Info} }},
	"Receipt": {func(c types.JID) any {
		return &events.Receipt{MessageSource: types.MessageSource{Chat: c, Sender: testPN}, MessageIDs: []types.MessageID{"MSG"}, Type: types.ReceiptTypeRead, Timestamp: time.Now()}
	}},
	"Contact": {func(c types.JID) any {
		return &events.Contact{JID: c, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana")}}
	}},
	// The JID is the person, and only the message says the chat.
	"PushName": {
		func(c types.JID) any {
			return &events.PushName{JID: testPN, NewPushName: "Ana", Message: &messageIn(c, nil).Info}
		},
		func(c types.JID) any { return &events.PushName{JID: c, NewPushName: "Ana"} },
	},
	"BusinessName": {
		func(c types.JID) any {
			return &events.BusinessName{JID: testPN, NewBusinessName: "Shop", Message: &messageIn(c, nil).Info}
		},
		func(c types.JID) any { return &events.BusinessName{JID: c, NewBusinessName: "Shop"} },
	},
}

// groupEvents only exist for groups.
var groupEvents = map[string][]func(types.JID) any{
	"GroupInfo": {
		func(c types.JID) any { return &events.GroupInfo{JID: c, Name: &types.GroupName{Name: "Group"}} },
		func(c types.JID) any { return &events.GroupInfo{JID: c, Join: []types.JID{testPN}} },
		func(c types.JID) any { return &events.GroupInfo{JID: c, Leave: []types.JID{testPN}} },
		func(c types.JID) any { return &events.GroupInfo{JID: c, Promote: []types.JID{testPN}} },
		func(c types.JID) any { return &events.GroupInfo{JID: c, Demote: []types.JID{testPN}} },
	},
	"JoinedGroup": {func(c types.JID) any { return &events.JoinedGroup{GroupInfo: types.GroupInfo{JID: c}} }},
}

func keyIn(chat types.JID) *waCommon.MessageKey {
	return &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), ID: proto.String("OLD")}
}

// A new type of event must be added to one of these lists, so that nobody forgets its group.
func TestEveryEventIsCoveredByGroupsAllow(t *testing.T) {
	source, err := os.ReadFile("event_emitter.go")
	if err != nil {
		t.Fatal(err)
	}
	covered := []string{
		"HistorySync", "Picture", // tests below
		"CallOffer", "CallOfferNotice", "CallPreAccept", "CallAccept", "CallTransport", "CallRelayLatency", "CallReject", "CallTerminate",
		"Connected", "Disconnected", "ConnectFailure", "StreamReplaced", "NewsletterLiveUpdate", // not about a group
	}
	for name := range chatEvents {
		covered = append(covered, name)
	}
	for name := range groupEvents {
		covered = append(covered, name)
	}
	handled := regexp.MustCompile(`case \*events\.(\w+):`).FindAllStringSubmatch(string(source), -1)
	if len(handled) < len(covered) {
		t.Fatalf("found only %d event types", len(handled))
	}
	for _, name := range handled {
		if !slices.Contains(covered, name[1]) {
			t.Errorf("events.%s has no groupsAllow test", name[1])
		}
	}
}

func TestGroupsAllowFiltersEveryEvent(t *testing.T) {
	on := true
	for _, tc := range []struct {
		option               string
		only                 *bool
		allow                []string
		listed, other, privy int
	}{
		{"no list", nil, nil, 1, 1, 1},
		{"list", nil, []string{testGroup.String()}, 1, 0, 1},
		{"two groups", nil, []string{unlistedGroup.String(), testGroup.String()}, 1, 1, 1},
		{"list and groupsOnly", &on, []string{testGroup.String()}, 1, 0, 0},
	} {
		check := func(name string, i int, event any, want int) {
			t.Helper()
			if got := groupsOnlyService(t, tc.only, tc.allow...)(event); len(got) != want {
				t.Errorf("%s, %s %d: sent %v, want %d", tc.option, name, i, got, want)
			}
		}
		for name, list := range chatEvents {
			for i, event := range list {
				listed := tc.listed
				if tc.only != nil && i == 0 && (name == "PushName" || name == "BusinessName") {
					listed = 0 // groupsOnly does not send people, even seen in a group
				}
				check(name+" listed", i, event(testGroup), listed)
				check(name+" other", i, event(unlistedGroup), tc.other)
				check(name+" private", i, event(testPN), tc.privy)
			}
		}
		for name, list := range groupEvents {
			for i, event := range list {
				check(name+" listed", i, event(testGroup), tc.listed)
				check(name+" other", i, event(unlistedGroup), tc.other)
			}
		}
	}
}

func TestGroupsAllowKeepsWhatIsNotAboutAGroup(t *testing.T) {
	send := groupsOnlyService(t, nil, testGroup.String())
	for _, event := range []any{&events.Connected{}, &events.Disconnected{}, messageIn(testNewsletterJID, &waE2E.Message{Conversation: proto.String("hi")})} {
		if got := send(event); len(got) != 1 {
			t.Errorf("%T: sent %v, want one webhook", event, got)
		}
	}
}

func TestGroupsAllowSilencesGroupCalls(t *testing.T) {
	on := true
	meta := func(id string, group types.JID) types.BasicCallMeta {
		return types.BasicCallMeta{From: testPN, CallID: id, GroupJID: group}
	}
	groupInfo := &waBinary.Node{Tag: "offer", Content: []waBinary.Node{{Tag: "audio"}, {Tag: "group_info"}}}
	audio := &waBinary.Node{Tag: "offer", Content: []waBinary.Node{{Tag: "audio"}}}
	starts := []struct {
		name  string
		event func(id string) any
		group bool
	}{
		{"listed group", func(id string) any { return &events.CallOffer{BasicCallMeta: meta(id, testGroup)} }, true},
		{"other group", func(id string) any { return &events.CallOffer{BasicCallMeta: meta(id, unlistedGroup)} }, true},
		{"group notice", func(id string) any {
			return &events.CallOfferNotice{BasicCallMeta: meta(id, types.EmptyJID), Type: "group"}
		}, true},
		{"group_info", func(id string) any {
			return &events.CallOffer{BasicCallMeta: meta(id, types.EmptyJID), Data: groupInfo}
		}, true},
		{"notice with group_info", func(id string) any {
			return &events.CallOfferNotice{BasicCallMeta: meta(id, types.EmptyJID), Data: groupInfo}
		}, true},
		{"private", func(id string) any { return &events.CallOffer{BasicCallMeta: meta(id, types.EmptyJID), Data: audio} }, false},
		{"private notice", func(id string) any { return &events.CallOfferNotice{BasicCallMeta: meta(id, types.EmptyJID)} }, false},
	}
	for _, tc := range []struct {
		option          string
		only            *bool
		allow           []string
		groups, private bool
	}{
		{"no option", nil, nil, true, true},
		{"list", nil, []string{testGroup.String()}, false, true},
		{"groupsOnly", &on, nil, true, false},
		{"list and groupsOnly", &on, []string{testGroup.String()}, false, false},
	} {
		for _, start := range starts {
			want := start.group && tc.groups || !start.group && tc.private
			check := func(got []string, event any, isGroup bool) {
				t.Helper()
				if (len(got) == 1) != want || want && strings.Contains(got[0], `"isGroup":true`) != isGroup {
					t.Errorf("%s, %s, %T: sent %v, want sent=%v isGroup=%v", tc.option, start.name, event, got, want, isGroup)
				}
			}
			send := groupsOnlyService(t, tc.only, tc.allow...)
			// Only the first signal says that it is a group.
			later := meta("C", types.EmptyJID)
			for _, event := range []any{
				start.event("C"), &events.CallOffer{BasicCallMeta: later}, &events.CallPreAccept{BasicCallMeta: later}, &events.CallAccept{BasicCallMeta: later},
				&events.CallTransport{BasicCallMeta: later}, &events.CallRelayLatency{BasicCallMeta: later},
				&events.CallReject{BasicCallMeta: later}, &events.CallTerminate{BasicCallMeta: later},
			} {
				check(send(event), event, start.group)
			}
			withoutID := start.event("")
			check(send(withoutID), withoutID, start.group)
		}
	}
}

// The sender writes the key, so an allowed chat can carry the key of another group.
func TestGroupsAllowChecksTheMessageKey(t *testing.T) {
	remove := func(chat, key types.JID) any {
		return messageIn(chat, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: keyIn(key)}})
	}
	edit := func(chat, key types.JID) any {
		return messageIn(chat, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: keyIn(key), EditedMessage: &waE2E.Message{Conversation: proto.String("new")}}})
	}
	history := func(chat, key types.JID) any {
		return &events.HistorySync{Data: &waHistorySync.HistorySync{Progress: proto.Uint32(50), Conversations: []*waHistorySync.Conversation{{ID: proto.String(chat.String()), Messages: []*waHistorySync.HistorySyncMsg{
			{Message: &waWeb.WebMessageInfo{Key: keyIn(key), Message: &waE2E.Message{Conversation: proto.String("old")}}},
		}}}}}
	}
	for name, event := range map[string]func(chat, key types.JID) any{"delete": remove, "edit": edit, "history": history} {
		for _, chat := range []types.JID{testGroup, testPN, unlistedGroup} {
			for key, want := range map[types.JID]int{testGroup: 1, unlistedGroup: 0, testPN: 1, types.EmptyJID: 1} {
				if chat == unlistedGroup {
					want = 0
				}
				if got := groupsOnlyService(t, nil, testGroup.String())(event(chat, key)); len(got) != want {
					t.Errorf("%s in %s with the key of %q: sent %v, want %d", name, chat, key, got, want)
				}
				if got := groupsOnlyService(t, nil)(event(chat, key)); len(got) != 1 {
					t.Errorf("no list, %s in %s with the key of %q: sent %v", name, chat, key, got)
				}
			}
		}
	}
}

func TestGroupsAllowKeepsOtherGroupsUnread(t *testing.T) {
	on := true
	for _, tc := range []struct {
		option string
		only   *bool
		allow  []string
		other  int
	}{
		{"no list", nil, nil, 1},
		{"list", nil, []string{testGroup.String()}, 0},
		{"list and groupsOnly", &on, []string{testGroup.String()}, 0},
	} {
		for chat, want := range map[types.JID]int{testGroup: 1, unlistedGroup: tc.other, testPN: 1} {
			core, logs := observer.New(zapcore.ErrorLevel)
			restore := zap.ReplaceGlobals(zap.New(core))
			instance := &models.Instance{ID: "instance-1", ReadMessages: &on, GroupsOnly: tc.only, GroupsAllow: tc.allow}
			lidMappedService(t).handleMessageEvent("instance-1", instance, messageIn(chat, &waE2E.Message{Conversation: proto.String("hi")}), nil)
			restore()
			// Offline, the attempt to mark as read is what fails.
			if got := logs.FilterMessage("failed to mark message as read").Len(); got != want {
				t.Errorf("%s, %s: marked as read %d times, want %d", tc.option, chat, got, want)
			}
		}
	}
}

// See callFiltered: direct calls matter more than the end of a group call that was in progress.
func TestCallOfUnknownOriginIsTakenAsDirect(t *testing.T) {
	end := &events.CallTerminate{BasicCallMeta: types.BasicCallMeta{From: testPN, CallID: "BEFORE-THE-RESTART"}}
	if got := groupsOnlyService(t, nil, testGroup.String())(end); len(got) != 1 {
		t.Errorf("sent %v, want the end of the call", got)
	}
}

// The filter only silences the webhook: automatic call rejection still runs.
func TestGroupsAllowStillRejectsCalls(t *testing.T) {
	on := true
	core, logs := observer.New(zapcore.ErrorLevel)
	defer zap.ReplaceGlobals(zap.New(core))()
	s := lidMappedService(t)
	instance := &models.Instance{ID: "instance-1", GroupsAllow: []string{testGroup.String()}, RejectCall: &on}
	s.handleCallOfferEvent("instance-1", instance, &events.CallOffer{BasicCallMeta: types.BasicCallMeta{From: testPN, CallID: "C", GroupJID: testGroup}}, map[webhookConfigEvent]bool{webhookConfigCall: true})
	// Offline, the attempt to reject is what fails.
	if len(s.emitter) != 0 || logs.FilterMessage("failed to reject call").Len() != 1 {
		t.Fatalf("webhooks=%d logs=%v", len(s.emitter), logs.All())
	}
}

func TestGroupsAllowSkipsPictureLookup(t *testing.T) {
	for jid, want := range map[types.JID]int{testGroup: 1, unlistedGroup: 0, testPN: 1} {
		t.Run(jid.String(), func(t *testing.T) {
			core, logs := observer.New(zapcore.WarnLevel)
			defer zap.ReplaceGlobals(zap.New(core))()
			groupsOnlyService(t, nil, testGroup.String())(&events.Picture{JID: jid})
			if got := logs.FilterMessageSnippet("skipping getPic").Len(); got != want {
				t.Fatalf("%d lookups, want %d", got, want)
			}
		})
	}
}

func TestGroupsAllowFiltersHistory(t *testing.T) {
	on := true
	history := func(progress uint32, chats ...types.JID) *events.HistorySync {
		data := &waHistorySync.HistorySync{
			SyncType: waHistorySync.HistorySync_RECENT.Enum(), Progress: proto.Uint32(progress),
			Pushnames: []*waHistorySync.Pushname{{ID: proto.String("5511666666666@s.whatsapp.net"), Pushname: proto.String("Ana")}},
		}
		for _, chat := range chats {
			data.Conversations = append(data.Conversations, &waHistorySync.Conversation{ID: proto.String(chat.String()), Name: proto.String("chat"), Messages: []*waHistorySync.HistorySyncMsg{{Message: &waWeb.WebMessageInfo{
				Key:     &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), ID: proto.String("H")},
				Message: &waE2E.Message{Conversation: proto.String("old")},
			}}}})
		}
		return &events.HistorySync{Data: data}
	}
	for _, only := range []*bool{nil, &on} {
		t.Run(fmt.Sprint("groupsOnly=", only != nil), func(t *testing.T) {
			send := groupsOnlyService(t, only, testGroup.String())
			event := history(50, testPN, unlistedGroup, testGroup)
			got := send(event)
			if slices.Contains(event.Data.Conversations, nil) {
				t.Error("the event was changed")
			}
			if len(got) != 2 { // messages.set and contacts.upsert
				t.Fatalf("sent %v, want 2", got)
			}
			private := only == nil
			for _, payload := range got {
				if !strings.Contains(payload, testGroup.String()) || strings.Contains(payload, unlistedGroup.String()) || strings.Contains(payload, testPN.User) != private {
					t.Errorf("unexpected chats in %s", payload)
				}
			}
			if strings.Contains(got[1], "5511666666666") != private {
				t.Errorf("unexpected push names in %s", got[1])
			}
			if got := strings.Join(send(history(70, unlistedGroup)), ""); strings.Contains(got, "messages.set") {
				t.Errorf("a filtered batch before the last was sent: %s", got)
			}
			last := send(history(100, unlistedGroup))
			if len(last) == 0 || !strings.Contains(last[0], `"data":[]`) || !strings.Contains(last[0], `"isLatest":true`) {
				t.Errorf("last batch sent %v, want an empty final messages.set", last)
			}
		})
	}
}

func TestGroupsAllowFiltersHistoryNames(t *testing.T) {
	names := func(ids ...string) *events.HistorySync {
		data := &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_PUSH_NAME.Enum(), Progress: proto.Uint32(50)}
		for _, id := range ids {
			data.Pushnames = append(data.Pushnames, &waHistorySync.Pushname{ID: proto.String(id), Pushname: proto.String("name")})
		}
		return &events.HistorySync{Data: data}
	}
	all := names(testPN.String(), unlistedGroup.String(), testGroup.String())
	for _, listed := range []bool{false, true} {
		var list []string
		if listed {
			list = []string{testGroup.String()}
		}
		send := groupsOnlyService(t, nil, list...)
		got := strings.Join(send(all), "")
		if !strings.Contains(got, testPN.User) || !strings.Contains(got, testGroup.String()) || strings.Contains(got, unlistedGroup.String()) == listed {
			t.Errorf("list=%v: sent %s", list, got)
		}
		if got := send(names(unlistedGroup.String())); len(got) == 0 != listed {
			t.Errorf("list=%v, only the other group: sent %v", list, got)
		}
	}
	on := true
	if got := groupsOnlyService(t, &on, testGroup.String())(all); len(got) != 0 {
		t.Errorf("groupsOnly sent %v", got)
	}
	if slices.Contains(all.Data.Pushnames, nil) {
		t.Error("the event was changed")
	}
}
