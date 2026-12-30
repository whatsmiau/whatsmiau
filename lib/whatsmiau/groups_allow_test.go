package whatsmiau

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/purpshell/meowcaller"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/models"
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
		{&events.CallTerminate{BasicCallMeta: meta("D", types.EmptyJID)}, true, ""},
		{&events.CallOffer{BasicCallMeta: meta("", types.EmptyJID)}, true, ""},
		// Nothing says where these come from.
		{&events.CallTerminate{BasicCallMeta: meta("", types.EmptyJID)}, false, ""},
		{&events.CallRelayLatency{BasicCallMeta: meta("E", types.EmptyJID)}, false, ""},
		{&events.CallOffer{BasicCallMeta: meta("E", unlistedGroup)}, false, unlistedGroup.String()},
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
			s.callOrigins.remember(callOriginKey("instance-1", fmt.Sprint(i)), testGroup.String(), time.Now())
		}
	}()
	for i := range calls {
		reading <- struct{}{}
		for known := false; !known; {
			data := &WookCallData{CallID: fmt.Sprint(i)}
			if known = s.resolveCallOrigin("instance-1", data); known != data.IsGroup || known != (data.GroupJID != "") {
				t.Fatalf("call %d: known=%v isGroup=%v group %q", i, known, data.IsGroup, data.GroupJID)
			}
		}
	}
}

func TestCallsAreRecognizedAfterARestart(t *testing.T) {
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	on := true
	var core *Whatsmiau
	service := func(id string, only *bool, list ...string) func(any) []string {
		s := lidMappedService(t)
		s.callBridges = xsync.NewMap[string, *callBridge]()
		core = s
		s.callOrigins.rdb = rdb
		s.instanceCache = xsync.NewMap[string, models.Instance]()
		s.handlerSemaphore = make(chan struct{}, 1)
		s.instanceCache.Store(id, models.Instance{ID: id, GroupsOnly: only, GroupsAllow: list, Webhook: models.InstanceWebhook{
			Enabled: &on, Url: "https://webhook.example", Events: []string{"CALL"},
		}})
		return func(evt any) []string {
			s.Handle(id)(evt)
			s.handlerSemaphore <- struct{}{} // the handler finished
			<-s.handlerSemaphore
			var sent []string
			for len(s.emitter) > 0 {
				raw, _ := json.Marshal((<-s.emitter).data)
				sent = append(sent, string(raw))
			}
			return sent
		}
	}
	meta := func(callID string, group types.JID) types.BasicCallMeta {
		return types.BasicCallMeta{From: testPN, CallID: callID, GroupJID: group}
	}
	for _, list := range [][]string{nil, {testGroup.String()}} {
		for _, only := range []*bool{nil, &on} {
			server.FlushAll()
			before := service("instance-1", only, list...)
			before(&events.CallOffer{BasicCallMeta: meta("LISTED", testGroup)})
			before(&events.CallOffer{BasicCallMeta: meta("OTHER", unlistedGroup)})
			before(&events.CallOffer{BasicCallMeta: meta("PRIVATE", types.EmptyJID)})
			// The less specific origin arrives last.
			before(&events.CallAccept{BasicCallMeta: meta("LATE", unlistedGroup)})
			before(&events.CallOfferNotice{BasicCallMeta: meta("LATE", types.EmptyJID), Type: "group"})
			before(&events.CallOfferNotice{BasicCallMeta: meta("NO-JID", types.EmptyJID), Type: "group"})
			// No offer arrives for a call placed by the instance.
			placed := &meowcaller.Call{}
			id := reflect.ValueOf(placed).Elem().FieldByName("id")
			reflect.NewAt(id.Type(), unsafe.Pointer(id.UnsafeAddr())).Elem().SetString("PLACED")
			core.trackOutgoingCall("instance-1", placed)
			if got := before(&events.CallAccept{BasicCallMeta: meta("PLACED", types.EmptyJID)}); (len(got) == 1) != (only == nil) {
				t.Errorf("list=%v groupsOnly=%v: accept of a placed call sent %v", list, only != nil, got)
			}

			after := service("instance-1", only, list...)
			for _, call := range []struct {
				id, group             string
				isGroup, listed, sent bool
			}{
				{"LISTED", testGroup.String(), true, true, true},
				{"OTHER", unlistedGroup.String(), true, false, true},
				{"LATE", unlistedGroup.String(), true, false, true},
				{"NO-JID", "", true, false, true},
				{"PRIVATE", "", false, true, only == nil},
				{"PLACED", "", false, true, only == nil},
				{"UNKNOWN", "", false, false, only == nil},
			} {
				want := call.sent && (list == nil || call.listed)
				got := after(&events.CallTerminate{BasicCallMeta: meta(call.id, types.EmptyJID)})
				if (len(got) == 1) != want {
					t.Errorf("list=%v groupsOnly=%v %s: sent %v, want sent=%v", list, only != nil, call.id, got, want)
					continue
				}
				if want && (strings.Contains(got[0], `"isGroup":true`) != call.isGroup || strings.Contains(got[0], "groupJid") != (call.group != "") || !strings.Contains(got[0], call.group)) {
					t.Errorf("list=%v groupsOnly=%v %s: sent %s", list, only != nil, call.id, got[0])
				}
			}
			if got := service("instance-2", nil, testGroup.String())(&events.CallTerminate{BasicCallMeta: meta("LISTED", types.EmptyJID)}); len(got) != 0 {
				t.Errorf("the call leaked to another instance: %v", got)
			}
		}
	}

	server.FastForward(callOriginTTL)
	if keys := server.Keys(); len(keys) != 0 {
		t.Errorf("not expired: %v", keys)
	}
}

func TestCallOriginInRedis(t *testing.T) {
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	now := time.Now()
	calls := callOrigins{rdb: rdb}
	if !calls.remember("C", callGroup, now) || !calls.remember("C", testGroup.String(), now) || calls.remember("C", testGroup.String(), now) || calls.remember("C", callPrivate, now) {
		t.Error("only a more specific origin is new")
	}
	// Handlers run at the same time, so the writes can arrive in any order.
	calls.save("C", testGroup.String())
	calls.save("C", callGroup)
	restarted := callOrigins{rdb: rdb}
	for range 2 {
		if got := restarted.find("C", now); got != testGroup.String() {
			t.Errorf("origin after a restart = %q", got)
		}
		server.FlushAll() // the next read comes from memory
	}
}

func TestCallOriginWithoutRedis(t *testing.T) {
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	server.Close()
	calls := callOrigins{rdb: rdb}
	now := time.Now()
	calls.remember("C", testGroup.String(), now)
	calls.save("C", testGroup.String())
	if got := calls.find("C", now); got != testGroup.String() {
		t.Errorf("origin in memory = %q", got)
	}
	if got := calls.find("other", now); got != "" {
		t.Errorf("unknown origin = %q", got)
	}
}

func TestCallOriginsAreBounded(t *testing.T) {
	var calls callOrigins
	now := time.Now()
	for i := range expiringCacheMax + 1 {
		calls.remember(fmt.Sprint(i), callGroup, now.Add(time.Duration(i)))
	}
	_, oldest := calls.get("0", now)
	_, second := calls.get("1", now)
	if len(calls.entries) != expiringCacheMax || oldest || !second {
		t.Fatalf("%d calls, oldest kept=%v, second kept=%v", len(calls.entries), oldest, second)
	}
	calls.remember("new", callGroup, now.Add(2*callOriginTTL))
	if len(calls.entries) != 1 {
		t.Fatalf("%d calls after they expired, want 1", len(calls.entries))
	}
}
