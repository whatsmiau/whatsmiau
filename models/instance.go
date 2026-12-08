package models

type Instance struct {
	ID              string          `json:"id,omitempty"`
	RejectCall      *bool           `json:"rejectCall,omitempty"`
	MsgCall         *string         `json:"msgCall,omitempty"`
	GroupsIgnore    *bool           `json:"groupsIgnore,omitempty"`
	AlwaysOnline    *bool           `json:"alwaysOnline,omitempty"`
	ReadMessages    *bool           `json:"readMessages,omitempty"`
	SyncFullHistory bool            `json:"syncFullHistory,omitempty"`
	SaveMedia       *bool           `json:"saveMedia,omitempty"`
	RemoteJID       string          `json:"remoteJID,omitempty"`
	Webhook         InstanceWebhook `json:"webhook,omitempty"`
	// Provider is empty (or "whatsmeow") for QR sessions and "cloud" for the official Cloud API.
	Provider string         `json:"provider,omitempty" validate:"omitempty,oneof=whatsmeow cloud"`
	Cloud    *InstanceCloud `json:"cloud,omitempty"`
	InstanceProxy
}

const ProviderCloud = "cloud"

type InstanceCloud struct {
	WabaID             string `json:"wabaId" validate:"required"`
	PhoneNumberID      string `json:"phoneNumberId" validate:"required"`
	DisplayPhoneNumber string `json:"displayPhoneNumber,omitempty"`
	// AccessToken is sealed with lib/secret before it is stored and never returned by the API.
	AccessToken string `json:"accessToken,omitempty" validate:"required"`
	Coexistence bool   `json:"coexistence,omitempty"`
}

func (i *Instance) IsCloud() bool {
	return i.Provider == ProviderCloud
}

// HideCloudToken removes the access token before the instance leaves the API.
func (i *Instance) HideCloudToken() {
	if i.Cloud == nil {
		return
	}
	cloud := *i.Cloud
	cloud.AccessToken = ""
	i.Cloud = &cloud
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
