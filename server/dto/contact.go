package dto

type ListContactsQuery struct {
	InstanceID string `json:"-" xml:"-" param:"instance" validate:"required" swaggerignore:"true"`
}
