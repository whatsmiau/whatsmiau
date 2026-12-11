package dto

type CreateCommunityRequest struct {
	InstanceID  string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	Subject     string `json:"subject" validate:"required,min=1,max=100"`
	Description string `json:"description,omitempty"`
}

type CreateCommunitySubGroupRequest struct {
	InstanceID   string   `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	Subject      string   `json:"subject" validate:"required,min=1,max=100"`
	ParentJid    string   `json:"parentJid" validate:"required"`
	Participants []string `json:"participants" validate:"omitempty,dive,required"`
	// Who can share recent message history with new members: all_member_share (default) or admin_share.
	MemberShareHistoryMode string `json:"memberShareHistoryMode,omitempty" validate:"omitempty,oneof=all_member_share admin_share" enums:"all_member_share,admin_share"`
}

type CommunityLinkGroupRequest struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	ParentJid  string `json:"parentJid" validate:"required"`
	ChildJid   string `json:"childJid" validate:"required"`
}

type CommunityJidQuery struct {
	InstanceID   string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	CommunityJid string `query:"communityJid" validate:"required"`
}

type CommunitySetJoinApprovalModeRequest struct {
	InstanceID   string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	CommunityJid string `json:"communityJid" validate:"required"`
	Mode         bool   `json:"mode"`
}

type CommunityUpdateRequestParticipantsRequest struct {
	InstanceID   string   `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	CommunityJid string   `json:"communityJid" validate:"required"`
	Action       string   `json:"action" validate:"required,oneof=approve reject"`
	Participants []string `json:"participants" validate:"omitempty,dive,required"`
}

type CommunitySetAddModeRequest struct {
	InstanceID   string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	CommunityJid string `json:"communityJid" validate:"required"`
	Mode         string `json:"mode" validate:"required,oneof=admin_add all_member_add"`
}
