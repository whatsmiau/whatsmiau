package dto

import (
	"encoding/json"

	"github.com/verbeux-ai/whatsmiau/models"
)

type CreateInstanceRequest struct {
	ID               string         `json:"id,omitempty" validate:"required_without=InstanceName"`
	InstanceName     string         `json:"instanceName,omitempty" validate:"required_without=InstanceID"`
	Migration        *MigrationData `json:"migration,omitempty"`
	*models.Instance                // optional arguments
}

type MigrationData struct {
	Creds   json.RawMessage   `json:"creds" validate:"required" swaggertype:"object"`
	PreKeys []MigrationPreKey `json:"preKeys,omitempty"`
}

type MigrationPreKey struct {
	KeyID   uint32          `json:"keyId"`
	Private MigrationBuffer `json:"private"`
}

type MigrationBuffer struct {
	Type string `json:"type"`
	Data string `json:"data"`
}

type CreateInstanceResponse struct {
	*models.Instance
	Migration *MigrationResult `json:"migration,omitempty"`
}

type MigrationResult struct {
	JID       string `json:"jid"`
	LID       string `json:"lid,omitempty"`
	PreKeys   int    `json:"preKeysImported"`
	Connected bool   `json:"connected"`
}

type UpdateInstanceRequest struct {
	ID           string `json:"-" xml:"-" param:"id" validate:"required" swaggerignore:"true"`
	GroupsIgnore *bool  `json:"groupsIgnore,omitempty"`
	GroupsOnly   *bool  `json:"groupsOnly,omitempty"`
	// JIDs of the only groups whose events are sent to the webhook, up to 100. Omit it or send null to keep the current list; [] sends every group. While it has a group, no group call is sent and messages of other groups are not marked as read automatically. Cannot be combined with groupsIgnore.
	GroupsAllow  []string `json:"groupsAllow,omitempty"`
	SaveMedia    *bool    `json:"saveMedia,omitempty"`
	ReadMessages *bool    `json:"readMessages,omitempty"`
	RejectCall   *bool    `json:"rejectCall,omitempty"`
	MsgCall      *string  `json:"msgCall,omitempty"`
	AlwaysOnline *bool    `json:"alwaysOnline,omitempty"`
	Webhook      struct {
		Enabled *bool    `json:"enabled,omitempty"`
		Base64  *bool    `json:"base64,omitempty"`
		URL     string   `json:"url,omitempty"`
		Events  []string `json:"events,omitempty"`
	} `json:"webhook,omitempty"`
	models.InstanceProxy
}

type UpdateInstanceResponse struct {
	*models.Instance
}

type ListInstancesRequest struct {
	InstanceName string `query:"instanceName"`
	ID           string `query:"id"`
}

type ListInstancesResponse struct {
	*models.Instance

	OwnerJID     string `json:"ownerJid,omitempty"`
	InstanceName string `json:"instanceName,omitempty"`
}

type ConnectInstanceRequest struct {
	ID     string `json:"-" xml:"-" param:"id" validate:"required" swaggerignore:"true"`
	Number string `json:"number" query:"number"`
}

type ConnectInstanceResponse struct {
	Message      string `json:"message,omitempty"`
	Connected    bool   `json:"connected"`
	Base64       string `json:"base64,omitempty"`
	PairingCode  string `json:"pairingCode,omitempty"`
	PairingError string `json:"pairingError,omitempty"`
	*models.Instance
}

type StatusInstanceRequest struct {
	ID string `json:"-" xml:"-" param:"id" validate:"required" swaggerignore:"true"`
}

type StatusInstanceResponse struct {
	ID       string                                        `json:"id,omitempty"`
	Status   string                                        `json:"state,omitempty"`
	Instance *StatusInstanceResponseEvolutionCompatibility `json:"instance,omitempty"`
}

type StatusInstanceResponseEvolutionCompatibility struct {
	InstanceName string `json:"instanceName,omitempty"`
	State        string `json:"state,omitempty"`
}

type BatchConnectionStatesRequest struct {
	InstanceNames []string `json:"instanceNames" validate:"required,min=1,max=10000" minLength:"1" maxLength:"128"`
}

type BatchConnectionState string

const (
	BatchConnectionStateOpen       BatchConnectionState = "open"
	BatchConnectionStateConnecting BatchConnectionState = "connecting"
	BatchConnectionStateQRCode     BatchConnectionState = "qr-code"
	BatchConnectionStateClosed     BatchConnectionState = "closed"
)

type BatchConnectionStatesResponse struct {
	ConnectionStates map[string]BatchConnectionState `json:"connectionStates"`
}

type DeleteInstanceRequest struct {
	ID string `json:"-" xml:"-" param:"id" validate:"required" swaggerignore:"true"`
}

type DeleteInstanceResponse struct {
	Message string `json:"message,omitempty"`
}

type LogoutInstanceRequest struct {
	ID string `json:"-" xml:"-" param:"id" validate:"required" swaggerignore:"true"`
}

type LogoutInstanceResponse struct {
	Message string `json:"message,omitempty"`
}

type RestartInstanceRequest struct {
	ID string `json:"-" xml:"-" param:"id" validate:"required" swaggerignore:"true"`
}

type RestartInstanceResponse struct {
	ID       string                           `json:"id,omitempty"`
	Status   string                           `json:"state,omitempty"`
	Instance *RestartInstanceEvoCompatibility `json:"instance,omitempty"`
}

type RestartInstanceEvoCompatibility struct {
	InstanceName string `json:"instanceName,omitempty"`
	Status       string `json:"status,omitempty"`
}
