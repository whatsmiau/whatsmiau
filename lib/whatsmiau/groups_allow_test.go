package whatsmiau

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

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

func TestGroupsAllowFiltersEveryEvent(t *testing.T) {
	on := true
	key := func(chat types.JID) *waCommon.MessageKey {
		return &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), ID: proto.String("OLD")}
	}
	perChat := map[string]func(types.JID) any{
		"message": func(c types.JID) any { return messageIn(c, &waE2E.Message{Conversation: proto.String("hi")}) },
		"delete": func(c types.JID) any {
			return messageIn(c, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: key(c)}})
		},
		"edit": func(c types.JID) any {
			return messageIn(c, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: key(c), EditedMessage: &waE2E.Message{Conversation: proto.String("new")}}})
		},
		"receipt": func(c types.JID) any {
			return &events.Receipt{MessageSource: types.MessageSource{Chat: c, Sender: testPN}, MessageIDs: []types.MessageID{"MSG"}, Type: types.ReceiptTypeRead, Timestamp: time.Now()}
		},
		"undecryptable": func(c types.JID) any { return &events.UndecryptableMessage{Info: messageIn(c, nil).Info} },
		"call": func(c types.JID) any {
			meta := types.BasicCallMeta{From: testPN, CallID: "CALL-" + c.User, Timestamp: time.Now()}
			if c.Server == types.GroupServer {
				meta.GroupJID = c
			}
			return &events.CallOffer{BasicCallMeta: meta}
		},
		"contact": func(c types.JID) any {
			return &events.Contact{JID: c, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana")}}
		},
		"push name":     func(c types.JID) any { return &events.PushName{JID: c, NewPushName: "Ana"} },
		"business name": func(c types.JID) any { return &events.BusinessName{JID: c, NewBusinessName: "Shop"} },
	}
	for name, event := range perChat {
		for _, tc := range []struct {
			option               string
			only                 *bool
			allow                []string
			listed, other, privy int
		}{
			{"no list", nil, nil, 1, 1, 1},
			{"list", nil, []string{testGroup.String()}, 1, 0, 1},
			{"list and groupsOnly", &on, []string{testGroup.String()}, 1, 0, 0},
			{"two groups", nil, []string{unlistedGroup.String(), testGroup.String()}, 1, 1, 1},
		} {
			t.Run(name+"/"+tc.option, func(t *testing.T) {
				send := groupsOnlyService(t, tc.only, tc.allow...)
				for chat, want := range map[types.JID]int{testGroup: tc.listed, unlistedGroup: tc.other, testPN: tc.privy} {
					if got := send(event(chat)); len(got) != want {
						t.Errorf("%s: sent %v, want %d", chat, got, want)
					}
				}
			})
		}
	}
}

func TestGroupsAllowFiltersGroupChanges(t *testing.T) {
	for name, event := range map[string]func(types.JID) any{
		"name":         func(c types.JID) any { return &events.GroupInfo{JID: c, Name: &types.GroupName{Name: "Group"}} },
		"participants": func(c types.JID) any { return &events.GroupInfo{JID: c, Join: []types.JID{testPN}} },
		"joined":       func(c types.JID) any { return &events.JoinedGroup{GroupInfo: types.GroupInfo{JID: c}} },
	} {
		t.Run(name, func(t *testing.T) {
			if got := groupsOnlyService(t, nil)(event(unlistedGroup)); len(got) != 1 {
				t.Errorf("no list: sent %v", got)
			}
			send := groupsOnlyService(t, nil, testGroup.String())
			if got := send(event(testGroup)); len(got) != 1 {
				t.Errorf("listed group: sent %v", got)
			}
			if got := send(event(unlistedGroup)); len(got) != 0 {
				t.Errorf("other group: sent %v", got)
			}
		})
	}
}

func TestGroupsAllowKeepsConnectionAndChannels(t *testing.T) {
	send := groupsOnlyService(t, nil, testGroup.String())
	for _, event := range []any{&events.Connected{}, &events.Disconnected{}, messageIn(testNewsletterJID, &waE2E.Message{Conversation: proto.String("hi")})} {
		if got := send(event); len(got) != 1 {
			t.Errorf("%T: sent %v, want one webhook", event, got)
		}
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

// Later signals may not carry the group, so the one seen before is used.
func TestGroupsAllowFollowsTheGroupOfTheCall(t *testing.T) {
	meta := func(id string, group types.JID) types.BasicCallMeta {
		return types.BasicCallMeta{From: testPN, CallID: id, GroupJID: group, Timestamp: time.Now()}
	}
	steps := []struct {
		event  any
		listed bool
		group  string
	}{
		{&events.CallOffer{BasicCallMeta: meta("A", testGroup)}, true, testGroup.String()},
		{&events.CallTerminate{BasicCallMeta: meta("A", types.EmptyJID)}, true, testGroup.String()},
		{&events.CallOfferNotice{BasicCallMeta: meta("A", types.EmptyJID), Type: "group"}, true, testGroup.String()},
		{&events.CallTerminate{BasicCallMeta: meta("A", types.EmptyJID)}, true, testGroup.String()},
		{&events.CallOffer{BasicCallMeta: meta("B", unlistedGroup)}, false, unlistedGroup.String()},
		{&events.CallTerminate{BasicCallMeta: meta("B", types.EmptyJID)}, false, unlistedGroup.String()},
		// The group is only known after the second signal.
		{&events.CallOfferNotice{BasicCallMeta: meta("C", types.EmptyJID), Type: "group"}, false, ""},
		{&events.CallAccept{BasicCallMeta: meta("C", testGroup)}, true, testGroup.String()},
		{&events.CallTerminate{BasicCallMeta: meta("C", types.EmptyJID)}, true, testGroup.String()},
		{&events.CallOffer{BasicCallMeta: meta("D", types.EmptyJID)}, true, ""},
	}
	for _, list := range [][]string{nil, {testGroup.String()}} {
		send := groupsOnlyService(t, nil, list...)
		for i, step := range steps {
			got := send(step.event)
			if want := list == nil || step.listed; (len(got) == 1) != want {
				t.Fatalf("list=%v step %d: sent %v, want sent=%v", list, i, got, want)
			}
			if len(got) == 1 && strings.Contains(got[0], "groupJid") != (step.group != "") || len(got) == 1 && !strings.Contains(got[0], step.group) {
				t.Fatalf("list=%v step %d: want group %q in %s", list, i, step.group, got[0])
			}
		}
	}
}

func TestGroupsAllowFiltersPushNames(t *testing.T) {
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

// The group can be recorded by another signal while this one is being handled.
func TestCallWithTheGroupIsAlwaysAGroupCall(t *testing.T) {
	s := lidMappedService(t)
	const calls = 5000
	reading := make(chan struct{})
	defer close(reading)
	go func() {
		for i := range calls {
			<-reading
			s.groupCalls.remember(groupCallKey("instance-1", fmt.Sprint(i)), testGroup.String(), time.Now())
		}
	}()
	for i := range calls {
		data := &WookCallData{CallID: fmt.Sprint(i)}
		reading <- struct{}{}
		for isGroup := false; !isGroup; {
			var groupJID string
			if groupJID, isGroup = s.groupOfCall("instance-1", data); isGroup != (groupJID != "") {
				t.Fatalf("call %d: group %q, isGroup=%v", i, groupJID, isGroup)
			}
		}
	}
}

func TestGroupCallCacheIsBounded(t *testing.T) {
	var calls groupCallCache
	now := time.Now()
	for i := range expiringCacheMax + 1 {
		calls.remember(fmt.Sprint(i), "", now.Add(time.Duration(i)))
	}
	_, oldest := calls.get("0", now)
	_, second := calls.get("1", now)
	if len(calls.entries) != expiringCacheMax || oldest || !second {
		t.Fatalf("%d calls, oldest kept=%v, second kept=%v", len(calls.entries), oldest, second)
	}
	calls.remember("new", "", now.Add(2*groupCallTTL))
	if len(calls.entries) != 1 {
		t.Fatalf("%d calls after they expired, want 1", len(calls.entries))
	}
}
