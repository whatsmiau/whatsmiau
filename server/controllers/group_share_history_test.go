package controllers

import (
	"net/http"
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/verbeux-ai/whatsmiau/lib/whatsmiau"
	"github.com/verbeux-ai/whatsmiau/server/dto"
)

func TestCreateGroupShareHistoryModeValidation(t *testing.T) {
	validate := validator.New()
	for _, mode := range []string{"", "all_member_share", "admin_share"} {
		group := dto.CreateGroupRequest{InstanceID: "i", Subject: "g", MemberShareHistoryMode: mode}
		if err := validate.Struct(&group); err != nil {
			t.Fatalf("group mode %q rejected: %v", mode, err)
		}
		sub := dto.CreateCommunitySubGroupRequest{InstanceID: "i", Subject: "g", ParentJid: "1@g.us", MemberShareHistoryMode: mode}
		if err := validate.Struct(&sub); err != nil {
			t.Fatalf("sub group mode %q rejected: %v", mode, err)
		}
	}
	for _, mode := range []string{"admin", "ALL_MEMBER_SHARE", "admin_add"} {
		group := dto.CreateGroupRequest{InstanceID: "i", Subject: "g", MemberShareHistoryMode: mode}
		if err := validate.Struct(&group); err == nil {
			t.Fatalf("group mode %q accepted", mode)
		}
		sub := dto.CreateCommunitySubGroupRequest{InstanceID: "i", Subject: "g", ParentJid: "1@g.us", MemberShareHistoryMode: mode}
		if err := validate.Struct(&sub); err == nil {
			t.Fatalf("sub group mode %q accepted", mode)
		}
	}
}

func TestMapGroupErrorMapsInvalidShareHistoryMode(t *testing.T) {
	code, message := mapGroupError(whatsmiau.ErrInvalidMemberShareHistoryMode)
	if code != http.StatusBadRequest || message != "invalid memberShareHistoryMode" {
		t.Fatalf("got %d %q", code, message)
	}
}
