package models

type Instance struct {
	ID              string          `json:"id,omitempty"`
	RejectCall      *bool           `json:"rejectCall,omitempty"`
	MsgCall         *string         `json:"msgCall,omitempty"`
	GroupsIgnore    *bool           `json:"groupsIgnore,omitempty"`
	GroupsOnly      *bool           `json:"groupsOnly,omitempty"`
	GroupsAllow     []string        `json:"groupsAllow,omitempty"` // JIDs of the only groups whose events are sent to the webhook, up to 100. Empty sends every group. While it has a group, no group call is sent and messages of other groups are not marked as read automatically. Cannot be combined with groupsIgnore.
	AlwaysOnline    *bool           `json:"alwaysOnline,omitempty"`
	ReadMessages    *bool           `json:"readMessages,omitempty"`
	SyncFullHistory bool            `json:"syncFullHistory,omitempty"`
	SaveMedia       *bool           `json:"saveMedia,omitempty"`
	RemoteJID       string          `json:"remoteJID,omitempty"`
	Webhook         InstanceWebhook `json:"webhook,omitempty"`
	InstanceProxy
}

type InstanceProxy struct {
	ProxyHost     string `json:"proxyHost,omitempty"`
	ProxyPort     string `json:"proxyPort,omitempty"`
	ProxyProtocol string `json:"proxyProtocol,omitempty"`
	ProxyUsername string `json:"proxyUsername,omitempty"`
	ProxyPassword string `json:"proxyPassword,omitempty"`
}

type InstanceWebhook struct {
	Enabled *bool             `json:"enabled,omitempty"`
	Url     string            `json:"url,omitempty"`
	Base64  *bool             `json:"base64,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Events  []string          `json:"events,omitempty"`
}

func (i *Instance) GroupOptionsConflict() bool {
	ignore := i.GroupsIgnore != nil && *i.GroupsIgnore
	only := i.GroupsOnly != nil && *i.GroupsOnly
	return ignore && (only || len(i.GroupsAllow) > 0)
}
