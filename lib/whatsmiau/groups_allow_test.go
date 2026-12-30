package whatsmiau

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/purpshell/meowcaller"
	"github.com/puzpuzpuz/xsync/v4"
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
		// Two groups in the same call: neither can be trusted for a signal without the group.
		{&events.CallAccept{BasicCallMeta: meta("F", unlistedGroup)}, false, unlistedGroup.String()},
		{&events.CallAccept{BasicCallMeta: meta("F", testGroup)}, true, testGroup.String()},
		{&events.CallTerminate{BasicCallMeta: meta("F", types.EmptyJID)}, false, ""},
		{&events.CallAccept{BasicCallMeta: meta("G", testGroup)}, true, testGroup.String()},
		{&events.CallAccept{BasicCallMeta: meta("G", unlistedGroup)}, false, unlistedGroup.String()},
		{&events.CallAccept{BasicCallMeta: meta("G", testGroup)}, true, testGroup.String()},
		{&events.CallTerminate{BasicCallMeta: meta("G", types.EmptyJID)}, false, ""},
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

func testRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	return server, rdb
}

// startCallService creates a service without memory of previous calls and returns how to send it events.
func startCallService(t *testing.T, rdb *redis.Client, instance models.Instance) (*Whatsmiau, func(any) []string) {
	on := true
	instance.Webhook = models.InstanceWebhook{Enabled: &on, Url: "https://webhook.example", Events: []string{"CALL"}}
	s := lidMappedService(t)
	s.callOrigins.rdb = rdb
	s.callBridges = xsync.NewMap[string, *callBridge]()
	s.instanceCache = xsync.NewMap[string, models.Instance]()
	s.instanceCache.Store(instance.ID, instance)
	s.handlerSemaphore = make(chan struct{}, 1)
	return s, func(evt any) (sent []string) {
		s.Handle(instance.ID)(evt)
		s.handlerSemaphore <- struct{}{} // the handler finished
		<-s.handlerSemaphore
		for len(s.emitter) > 0 {
			raw, _ := json.Marshal((<-s.emitter).data)
			sent = append(sent, string(raw))
		}
		return sent
	}
}

func callMeta(callID string, group types.JID) types.BasicCallMeta {
	return types.BasicCallMeta{From: testPN, CallID: callID, GroupJID: group}
}

func TestCallsAreRecognizedAfterARestart(t *testing.T) {
	server, rdb := testRedis(t)
	on := true
	for _, list := range [][]string{nil, {testGroup.String()}} {
		for _, only := range []*bool{nil, &on} {
			server.FlushAll()
			instance := models.Instance{ID: "instance-1", GroupsOnly: only, GroupsAllow: list}
			core, before := startCallService(t, rdb, instance)
			before(&events.CallAccept{BasicCallMeta: callMeta("LISTED", testGroup)})
			before(&events.CallAccept{BasicCallMeta: callMeta("OTHER", unlistedGroup)})
			before(&events.CallOffer{BasicCallMeta: callMeta("PRIVATE", types.EmptyJID)})
			// The less specific origin arrives last.
			before(&events.CallAccept{BasicCallMeta: callMeta("LATE", unlistedGroup)})
			before(&events.CallOfferNotice{BasicCallMeta: callMeta("LATE", types.EmptyJID), Type: "group"})
			before(&events.CallOfferNotice{BasicCallMeta: callMeta("NO-JID", types.EmptyJID), Type: "group"})
			groupInfo := &waBinary.Node{Tag: "offer", Content: []waBinary.Node{{Tag: "audio"}, {Tag: "group_info"}}}
			if got := before(&events.CallOffer{BasicCallMeta: callMeta("GROUP-INFO", types.EmptyJID), Data: groupInfo}); (len(got) == 1) != (list == nil) || list == nil && !strings.Contains(got[0], `"isGroup":true`) {
				t.Errorf("list=%v groupsOnly=%v: offer with group_info sent %v", list, only != nil, got)
			}
			before(&events.CallOffer{BasicCallMeta: callMeta("PRIVATE", types.EmptyJID), Data: &waBinary.Node{Tag: "offer", Content: []waBinary.Node{{Tag: "audio"}}}})
			// No offer arrives for a call placed by the instance.
			placed := &meowcaller.Call{}
			id := reflect.ValueOf(placed).Elem().FieldByName("id")
			reflect.NewAt(id.Type(), unsafe.Pointer(id.UnsafeAddr())).Elem().SetString("PLACED")
			core.trackOutgoingCall("instance-1", placed)

			// Each signal arrives first at a service that has just restarted, then at the same one.
			offer := func(id string) any { return &events.CallOffer{BasicCallMeta: callMeta(id, types.EmptyJID)} }
			notice := func(id string) any { return &events.CallOfferNotice{BasicCallMeta: callMeta(id, types.EmptyJID)} }
			accept := func(id string) any { return &events.CallAccept{BasicCallMeta: callMeta(id, types.EmptyJID)} }
			terminate := func(id string) any { return &events.CallTerminate{BasicCallMeta: callMeta(id, types.EmptyJID)} }
			for i, signals := range [][]func(string) any{{terminate}, {accept, terminate}, {offer, terminate}, {notice, terminate}, {terminate}} {
				_, after := startCallService(t, rdb, instance)
				for _, call := range []struct {
					id, group             string
					isGroup, listed, sent bool
				}{
					{"LISTED", testGroup.String(), true, true, true},
					{"OTHER", unlistedGroup.String(), true, false, true},
					{"LATE", unlistedGroup.String(), true, false, true},
					{"NO-JID", "", true, false, true},
					{"GROUP-INFO", "", true, false, true},
					{"PRIVATE", "", false, true, only == nil},
					{"PLACED", "", false, true, only == nil},
					{"UNKNOWN", "", false, false, only == nil},
				} {
					if call.id == "UNKNOWN" && i > 1 {
						continue // the offer says that it is private
					}
					want := call.sent && (list == nil || call.listed)
					for _, signal := range signals {
						evt := signal(call.id)
						got := after(evt)
						if (len(got) == 1) != want {
							t.Errorf("list=%v groupsOnly=%v %s %T: sent %v, want sent=%v", list, only != nil, call.id, evt, got, want)
							continue
						}
						if want && (strings.Contains(got[0], `"isGroup":true`) != call.isGroup || strings.Contains(got[0], "groupJid") != (call.group != "") || !strings.Contains(got[0], call.group)) {
							t.Errorf("list=%v groupsOnly=%v %s %T: sent %s", list, only != nil, call.id, evt, got[0])
						}
					}
				}
			}
			_, other := startCallService(t, rdb, models.Instance{ID: "instance-2", GroupsAllow: []string{testGroup.String()}})
			if got := other(terminate("LISTED")); len(got) != 0 {
				t.Errorf("the call leaked to another instance: %v", got)
			}
		}
	}
}

func TestCallExpiresInEveryService(t *testing.T) {
	server, rdb := testRedis(t)
	instance := models.Instance{ID: "instance-1", GroupsAllow: []string{testGroup.String()}}
	terminate := &events.CallTerminate{BasicCallMeta: callMeta("C", types.EmptyJID)}
	_, first := startCallService(t, rdb, instance)
	first(&events.CallAccept{BasicCallMeta: callMeta("C", testGroup)})

	server.FastForward(23 * time.Hour)
	restarted, send := startCallService(t, rdb, instance)
	if got := send(terminate); len(got) != 1 || !strings.Contains(got[0], testGroup.String()) {
		t.Fatalf("after 23 hours: sent %v", got)
	}

	server.FastForward(2 * time.Hour)
	for key, entry := range restarted.callOrigins.entries {
		entry.expiry = entry.expiry.Add(-2 * time.Hour)
		restarted.callOrigins.entries[key] = entry
	}
	if got := send(terminate); len(got) != 0 {
		t.Errorf("after 25 hours, same service: sent %v", got)
	}
	_, send = startCallService(t, rdb, instance)
	if got := send(terminate); len(got) != 0 {
		t.Errorf("after 25 hours, new service: sent %v", got)
	}
}

// Restarts and evictions must not change what is known about a call. The reference never restarts.
func TestCallOriginIsTheSameWithAndWithoutRestarts(t *testing.T) {
	server, rdb := testRedis(t)
	rnd := rand.New(rand.NewSource(1))
	for round := range 300 {
		server.FlushAll()
		var reference callOrigins
		calls := &callOrigins{rdb: rdb}
		now := time.Now()
		var steps []string
		for range 30 {
			switch step := rnd.Intn(10); step {
			case 0, 1, 2, 9:
				origin := map[int]string{0: callPrivate, 1: callGroup, 2: testGroup.String(), 9: unlistedGroup.String()}[step]
				steps = append(steps, origin)
				reference.remember("C", origin, now)
				calls.remember("C", origin, now)
				calls.find("C", now)
			case 3, 4:
				steps = append(steps, "restart")
				calls = &callOrigins{rdb: rdb}
				continue // the next signal can be the first thing the new service sees
			case 5:
				steps = append(steps, "redis down for 5h", testGroup.String())
				server.Close()
				reference.remember("C", testGroup.String(), now)
				calls.remember("C", testGroup.String(), now)
				calls.find("C", now)
				if err := server.Restart(); err != nil {
					t.Fatal(err)
				}
				now = now.Add(5 * time.Hour)
				server.FastForward(5 * time.Hour)
			default:
				wait := time.Duration(1+rnd.Intn(15)) * time.Hour
				steps = append(steps, wait.String())
				now = now.Add(wait)
				server.FastForward(wait)
			}
			got, checked := calls.find("C", now)
			if want, _ := reference.find("C", now); got != want || !checked {
				t.Fatalf("round %d: origin %q, want %q after %v", round, got, want, steps)
			}
		}
	}
}

type redisDownHook struct {
	afterPipelineHook
	down *bool
}

func (h redisDownHook) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	if *h.down {
		return ctx, errors.New("simulated")
	}
	return ctx, nil
}

// Every signal, for every origin known before it, with and without a restart, Redis, a list and
// groupsOnly. A second signal says nothing about the origin, and a third arrives when Redis is back.
func TestEveryCallSignalIsFiltered(t *testing.T) {
	server, rdb := testRedis(t)
	down := false
	rdb.AddHook(redisDownHook{afterPipelineHook{func() {}}, &down})
	on := true
	listed, unlisted := testGroup.String(), unlistedGroup.String()
	groupInfo := &waBinary.Node{Tag: "offer", Content: []waBinary.Node{{Tag: "group_info"}}}
	signals := []struct {
		name  string
		says  string // without a group JID
		event func(types.BasicCallMeta) any
	}{
		{"offer", callPrivate, func(m types.BasicCallMeta) any { return &events.CallOffer{BasicCallMeta: m} }},
		{"offer with group_info", callGroup, func(m types.BasicCallMeta) any { return &events.CallOffer{BasicCallMeta: m, Data: groupInfo} }},
		{"notice", callPrivate, func(m types.BasicCallMeta) any { return &events.CallOfferNotice{BasicCallMeta: m} }},
		{"group notice", callGroup, func(m types.BasicCallMeta) any { return &events.CallOfferNotice{BasicCallMeta: m, Type: "group"} }},
		{"preaccept", "", func(m types.BasicCallMeta) any { return &events.CallPreAccept{BasicCallMeta: m} }},
		{"accept", "", func(m types.BasicCallMeta) any { return &events.CallAccept{BasicCallMeta: m} }},
		{"transport", "", func(m types.BasicCallMeta) any { return &events.CallTransport{BasicCallMeta: m} }},
		{"relaylatency", "", func(m types.BasicCallMeta) any { return &events.CallRelayLatency{BasicCallMeta: m} }},
		{"reject", "", func(m types.BasicCallMeta) any { return &events.CallReject{BasicCallMeta: m} }},
		{"terminate", "", func(m types.BasicCallMeta) any { return &events.CallTerminate{BasicCallMeta: m} }},
	}
	first := map[string]any{
		callPrivate: signals[0].event(callMeta("C", types.EmptyJID)),
		callGroup:   signals[3].event(callMeta("C", types.EmptyJID)),
		listed:      signals[5].event(callMeta("C", testGroup)),
		unlisted:    signals[5].event(callMeta("C", unlistedGroup)),
	}
	terminate := signals[9].event
	for i := range 2 * 2 * 2 * 2 * 2 {
		var list []string
		var only *bool
		if i&1 != 0 {
			list = []string{listed}
		}
		if i&2 != 0 {
			only = &on
		}
		restarted, redisDown, callID := i&4 != 0, i&8 != 0, "C"
		if i&16 != 0 {
			callID = ""
		}
		instance := models.Instance{ID: "instance-1", GroupsOnly: only, GroupsAllow: list}
		for _, before := range []string{"", callPrivate, callGroup, listed, unlisted} {
			for _, signal := range signals {
				for _, group := range []types.JID{types.EmptyJID, testGroup, unlistedGroup} {
					down = false
					server.FlushAll()
					_, send := startCallService(t, rdb, instance)
					if before != "" {
						send(first[before])
					}
					if restarted {
						_, send = startCallService(t, rdb, instance)
					}
					down = redisDown

					says := signal.says
					if !group.IsEmpty() {
						says = group.String()
					}
					check := func(step string, evt any, origin string, checked bool) {
						t.Helper()
						isGroup, want := origin == callGroup || origin == callGroups, false
						switch origin {
						case "":
							want = only == nil && list == nil
						case callPrivate:
							want = only == nil && (list == nil || checked)
						case callGroup, callGroups:
							want = list == nil
						default:
							isGroup, want = true, list == nil || origin == listed
						}
						got := send(evt)
						wrong := (len(got) == 1) != want
						if !wrong && want {
							var body struct{ Data WookCallData }
							if err := json.Unmarshal([]byte(got[0]), &body); err != nil {
								t.Fatal(err)
							}
							wrong = body.Data.IsGroup != isGroup || body.Data.GroupJID != "" && body.Data.GroupJID != origin || body.Data.GroupJID == "" && strings.Contains(origin, "@")
						}
						if wrong {
							t.Errorf("list=%v groupsOnly=%v restarted=%v redisDown=%v id=%q before=%q %s group=%q, %s: sent %v, want sent=%v origin=%q", list != nil, only != nil, restarted, redisDown, callID, before, signal.name, group, step, got, want, origin)
						}
					}
					if callID == "" {
						check("signal", signal.event(callMeta("", group)), says, true)
						check("next", terminate(callMeta("", types.EmptyJID)), "", true)
						if keys := server.Keys(); before == "" && len(keys) != 0 {
							t.Errorf("%s without a call ID was saved: %v", signal.name, keys)
						}
						continue
					}
					// Without Redis, only what this service has already checked is certain.
					remembered, checked := before, !redisDown || !restarted && before != ""
					if redisDown && restarted {
						remembered = ""
					}
					own := mostSpecificOrigin(remembered, says)
					if !group.IsEmpty() {
						own = says // the group of the signal itself is always used
					}
					check("signal", signal.event(callMeta(callID, group)), own, checked)
					check("next", terminate(callMeta(callID, types.EmptyJID)), mostSpecificOrigin(remembered, says), checked)
					down = false
					check("redis back", terminate(callMeta(callID, types.EmptyJID)), mostSpecificOrigin(before, says), true)
				}
			}
		}
	}
}

// Handlers run at the same time, so another signal can be handled before the origin is shared.
func TestCallOriginIsReadBeforeItIsShared(t *testing.T) {
	_, rdb := testRedis(t)
	now := time.Now()
	before := callOrigins{rdb: rdb}
	before.remember("C", testGroup.String(), now)
	before.find("C", now)
	after := callOrigins{rdb: rdb}
	after.remember("C", callPrivate, now)
	for range 2 {
		if got, _ := after.find("C", now); got != testGroup.String() {
			t.Errorf("origin = %q", got)
		}
	}
}

type afterPipelineHook struct{ run func() }

func (afterPipelineHook) BeforeProcess(ctx context.Context, _ redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (afterPipelineHook) AfterProcess(context.Context, redis.Cmder) error { return nil }
func (afterPipelineHook) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (h afterPipelineHook) AfterProcessPipeline(context.Context, []redis.Cmder) error {
	h.run()
	return nil
}

func TestGroupFoundWhileRedisAnswers(t *testing.T) {
	_, rdb := testRedis(t)
	now := time.Now()
	calls := callOrigins{rdb: rdb}
	calls.remember("C", callPrivate, now)
	var once sync.Once
	rdb.AddHook(afterPipelineHook{func() {
		once.Do(func() { calls.remember("C", testGroup.String(), now) })
	}})
	if got, _ := calls.find("C", now); got != testGroup.String() {
		t.Errorf("origin = %q", got)
	}
	calls.find("C", now) // the handler of the other signal
	restarted := callOrigins{rdb: rdb}
	if got, _ := restarted.find("C", now); got != testGroup.String() {
		t.Errorf("origin after a restart = %q", got)
	}
	restarted.find("unknown", now)
	if len(restarted.entries) != 1 {
		t.Errorf("%d calls in memory, want 1", len(restarted.entries))
	}
}

func TestCallOriginIsSavedWhenRedisReturns(t *testing.T) {
	server, rdb := testRedis(t)
	calls := callOrigins{rdb: rdb}
	now := time.Now()
	calls.remember("C", callPrivate, now)
	calls.find("C", now)
	server.Close()
	calls.remember("C", testGroup.String(), now)
	if got, _ := calls.find("C", now); got != testGroup.String() {
		t.Errorf("origin without redis = %q", got)
	}
	if err := server.Restart(); err != nil {
		t.Fatal(err)
	}
	calls.find("C", now)
	restarted := callOrigins{rdb: rdb}
	if got, _ := restarted.find("C", now); got != testGroup.String() {
		t.Errorf("origin after a restart = %q", got)
	}
}

func TestCallOriginWithoutRedis(t *testing.T) {
	server, rdb := testRedis(t)
	server.Close()
	calls := callOrigins{rdb: rdb}
	now := time.Now()
	calls.remember("C", testGroup.String(), now)
	if got, _ := calls.find("C", now); got != testGroup.String() {
		t.Errorf("origin in memory = %q", got)
	}
	if got, _ := calls.find("other", now); got != "" {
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
