package whatsmiau

import (
	"context"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// The client is offline: the server lookups fail and the stored LID is used.
func TestPresenceJIDMatchesMessageDestination(t *testing.T) {
	s := lidMappedService(t)
	client, _ := s.clients.Load("instance-1")
	unmapped := types.NewJID("14155550100", types.DefaultUserServer)
	group := types.NewJID("120363000000000000", types.GroupServer)
	for _, tc := range []struct {
		name     string
		to, want types.JID
	}{
		{name: "stored LID", to: testPN, want: testLID},
		{name: "already a LID", to: testLID, want: testLID},
		{name: "lookup failure", to: unmapped, want: unmapped},
		{name: "group", to: group, want: group},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			if got := s.presenceJID(context.Background(), client, tc.to); got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
			if elapsed := time.Since(start); elapsed > typingLookupTimeout+time.Second {
				t.Fatalf("lookup took %s", elapsed)
			}
		})
	}
}

// The pause must reach the address of the indicator, even when the LID only
// becomes known between the two. Offline, only the address matters here.
func TestChatPresenceKeepsAddressForNextCall(t *testing.T) {
	s := lidMappedService(t)
	client, _ := s.clients.Load("instance-1")
	mapped := client.Store.LIDs
	for _, tc := range []struct {
		name  string
		first store.LIDStore
		want  types.JID
	}{
		{name: "LID known", first: mapped, want: testLID},
		{name: "LID found later", first: &store.NoopStore{}, want: testPN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			to := testPN
			request := &ChatPresenceRequest{InstanceID: "instance-1", RemoteJID: &to, Presence: types.ChatPresenceComposing}
			for _, lids := range []store.LIDStore{tc.first, mapped} {
				client.Store.LIDs = lids
				_ = s.ChatPresence(context.Background(), request)
				if request.sentTo == nil || *request.sentTo != tc.want {
					t.Fatalf("got %v, want %s", request.sentTo, tc.want)
				}
			}
		})
	}
}
