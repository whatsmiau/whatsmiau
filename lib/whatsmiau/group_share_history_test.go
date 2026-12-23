package whatsmiau

import (
	"context"
	"errors"
	"testing"

	"github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/types"
	"github.com/puzpuzpuz/xsync/v4"
)

func TestMemberShareHistoryMode(t *testing.T) {
	tests := []struct {
		in   string
		want types.GroupMemberShareGroupHistoryMode
	}{
		// Omitted: whatsmeow fills in its default (all_member_share).
		{"", ""},
		{"all_member_share", types.GroupMemberShareGroupHistoryModeAllMember},
		{"admin_share", types.GroupMemberShareGroupHistoryModeAdmin},
	}
	for _, tt := range tests {
		got, err := memberShareHistoryMode(tt.in)
		if err != nil || got != tt.want {
			t.Fatalf("memberShareHistoryMode(%q) = %q, %v; want %q", tt.in, got, err, tt.want)
		}
	}
	for _, in := range []string{"admin", "ALL_MEMBER_SHARE", "admin_add"} {
		if _, err := memberShareHistoryMode(in); !errors.Is(err, ErrInvalidMemberShareHistoryMode) {
			t.Fatalf("memberShareHistoryMode(%q) error = %v, want ErrInvalidMemberShareHistoryMode", in, err)
		}
	}
}

func TestCreateGroupReq(t *testing.T) {
	participants := []types.JID{types.NewJID("5511999999999", types.DefaultUserServer)}
	parent := types.NewJID("120363000000000000", types.GroupServer)

	group := createGroupReq("Group", participants, nil, types.GroupMemberShareGroupHistoryModeAdmin)
	if group.Name != "Group" || len(group.Participants) != 1 || group.MemberShareGroupHistoryMode != types.GroupMemberShareGroupHistoryModeAdmin {
		t.Fatalf("unexpected group request: %+v", group)
	}
	if !group.LinkedParentJID.IsEmpty() || group.IsParent {
		t.Fatalf("group request must not be linked or a community: %+v", group)
	}

	sub := createGroupReq("Sub", participants, &parent, "")
	if sub.LinkedParentJID != parent || sub.MemberShareGroupHistoryMode != "" || sub.IsParent {
		t.Fatalf("unexpected sub group request: %+v", sub)
	}
}

// An invalid mode is rejected before touching the instance or WhatsApp.
func TestCreateGroupRejectsInvalidShareHistoryMode(t *testing.T) {
	service := &Whatsmiau{clients: xsync.NewMap[string, *whatsmeow.Client]()}
	parent := types.NewJID("120363000000000000", types.GroupServer)

	if _, err := service.CreateGroup(context.Background(), &CreateGroupRequest{InstanceID: "missing", Subject: "g", MemberShareHistoryMode: "x"}); !errors.Is(err, ErrInvalidMemberShareHistoryMode) {
		t.Fatalf("CreateGroup error = %v, want ErrInvalidMemberShareHistoryMode", err)
	}
	if _, err := service.CreateCommunitySubGroup(context.Background(), &CreateSubGroupRequest{InstanceID: "missing", Subject: "g", ParentJID: &parent, MemberShareHistoryMode: "x"}); !errors.Is(err, ErrInvalidMemberShareHistoryMode) {
		t.Fatalf("CreateCommunitySubGroup error = %v, want ErrInvalidMemberShareHistoryMode", err)
	}
	// Valid modes go on to the instance lookup.
	if _, err := service.CreateGroup(context.Background(), &CreateGroupRequest{InstanceID: "missing", Subject: "g"}); !errors.Is(err, whatsmeow.ErrClientIsNil) {
		t.Fatalf("CreateGroup error = %v, want ErrClientIsNil", err)
	}
	if _, err := service.CreateCommunitySubGroup(context.Background(), &CreateSubGroupRequest{InstanceID: "missing", Subject: "g", ParentJID: &parent, MemberShareHistoryMode: "admin_share"}); !errors.Is(err, whatsmeow.ErrClientIsNil) {
		t.Fatalf("CreateCommunitySubGroup error = %v, want ErrClientIsNil", err)
	}
	if _, err := service.CreateCommunitySubGroup(context.Background(), &CreateSubGroupRequest{InstanceID: "missing", Subject: "g"}); err == nil {
		t.Fatal("CreateCommunitySubGroup without parent must fail")
	}
}
