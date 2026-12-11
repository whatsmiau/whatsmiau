package dto

type NewsletterInstanceRequest struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
}

type NewsletterJidQuery struct {
	InstanceID    string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	NewsletterJid string `query:"newsletterJid" validate:"required"`
}

type NewsletterInviteQuery struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	// InviteCode accepts the bare code or a https://whatsapp.com/channel/ link.
	InviteCode string `query:"inviteCode" validate:"required"`
}

type CreateNewsletterRequest struct {
	InstanceID  string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	Name        string `json:"name" validate:"required" example:"Daily Deals"`
	Description string `json:"description,omitempty" example:"The best offers of the day"`
	// Picture can be an http(s) URL, a data: URI or raw base64 of an image (JPEG recommended).
	Picture string `json:"picture,omitempty"`
}

type NewsletterJidRequest struct {
	InstanceID    string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
	NewsletterJid string `json:"newsletterJid" validate:"required" example:"120363000000000001@newsletter"`
}

type NewsletterActionResponse struct {
	NewsletterJid string `json:"newsletterJid" example:"120363000000000001@newsletter"`
	Action        string `json:"action" enums:"follow,unfollow,mute,unmute"`
}
