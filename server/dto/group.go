package dto

type CreateGroupRequest struct {
	InstanceID          string   `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	Subject             string   `json:"subject" validate:"required,min=1,max=100"`
	Description         string   `json:"description,omitempty"`
	Participants        []string `json:"participants" validate:"omitempty,dive,required"`
	PromoteParticipants bool     `json:"promoteParticipants,omitempty"`
	// Who can share recent message history with new members: all_member_share (default) or admin_share.
	MemberShareHistoryMode string `json:"memberShareHistoryMode,omitempty" validate:"omitempty,oneof=all_member_share admin_share" enums:"all_member_share,admin_share"`
}

type GroupSubjectRequest struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid   string `json:"groupJid" validate:"required"`
	Subject    string `json:"subject" validate:"required,min=1,max=100"`
}

type GroupPictureRequest struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid   string `json:"groupJid" validate:"required"`
	// Image can be either a base64-encoded JPEG or a URL pointing to a JPEG.
	Image string `json:"image" validate:"required"`
}

type GroupDescriptionRequest struct {
	InstanceID  string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid    string `json:"groupJid" validate:"required"`
	Description string `json:"description"`
}

type GroupJidQuery struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid   string `query:"groupJid" validate:"required"`
}

type FetchAllGroupsQuery struct {
	InstanceID      string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GetParticipants string `query:"getParticipants"`
}

type GroupInviteCodeQuery struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	InviteCode string `query:"inviteCode" validate:"required"`
}

type GroupSendInviteRequest struct {
	InstanceID  string   `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid    string   `json:"groupJid" validate:"required"`
	Description string   `json:"description,omitempty"`
	Numbers     []string `json:"numbers" validate:"required,min=1,dive,required"`
}

type GroupUpdateParticipantRequest struct {
	InstanceID   string   `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid     string   `json:"groupJid" validate:"required"`
	Action       string   `json:"action" validate:"required,oneof=add remove promote demote"`
	Participants []string `json:"participants" validate:"required,min=1,dive,required"`
}

type GroupUpdateSettingRequest struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid   string `json:"groupJid" validate:"required"`
	Action     string `json:"action" validate:"required,oneof=announcement not_announcement locked unlocked"`
}

type GroupSetMemberAddModeRequest struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid   string `json:"groupJid" validate:"required"`
	Mode       string `json:"mode" validate:"required,oneof=admin_add all_member_add"`
}

type GroupToggleEphemeralRequest struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid   string `json:"groupJid" validate:"required"`
	Expiration uint32 `json:"expiration" validate:"oneof=0 86400 604800 7776000"`
}

type GroupRevokeInviteRequest struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid   string `json:"groupJid" validate:"required"`
}

type GroupLeaveRequest struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	GroupJid   string `query:"groupJid" validate:"required"`
}
