// Package cloud talks to Meta's WhatsApp Cloud API for instances with provider "cloud".
package cloud

import (
	"context"
	"errors"
	"net/http"
	"time"

	whatsappbusiness "github.com/verbeux-ai/whatsapp-business"
	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/lib/secret"
	"github.com/verbeux-ai/whatsmiau/models"
)

var ErrNotCloud = errors.New("instance is not a cloud instance")

var httpClient = &http.Client{Timeout: 15 * time.Second}

// Client opens the sealed access token and returns a Graph API client bound to the instance's number.
func Client(instance *models.Instance) (*whatsappbusiness.Client, error) {
	if instance == nil || !instance.IsCloud() || instance.Cloud == nil {
		return nil, ErrNotCloud
	}
	key, err := secret.ParseKey(env.Env.CloudTokenEncKey)
	if err != nil {
		return nil, err
	}
	token, err := secret.Open(key, instance.Cloud.AccessToken)
	if err != nil {
		return nil, err
	}
	return whatsappbusiness.NewClient(
		whatsappbusiness.WithToken(token),
		whatsappbusiness.WithPhoneNumberId(instance.Cloud.PhoneNumberID),
		whatsappbusiness.WithBaseUrl(env.Env.MetaGraphURL),
		whatsappbusiness.WithHttpClient(httpClient),
	), nil
}

// SendText sends a text message to a phone number (digits only) and returns the Cloud API message id (wamid).
func SendText(ctx context.Context, instance *models.Instance, to, text string, previewURL bool, replyTo string) (string, error) {
	client, err := Client(instance)
	if err != nil {
		return "", err
	}
	var options []whatsappbusiness.SendMessageOption
	if replyTo != "" {
		options = append(options, whatsappbusiness.WithReplyMessage(replyTo))
	}
	message := whatsappbusiness.TextMessage{Body: text}
	if previewURL {
		message.PreviewUrl = &previewURL
	}
	response, err := client.SendTextMessage(ctx, to, message, options...)
	if err != nil {
		return "", err
	}
	if len(response.Messages) == 0 || response.Messages[0].Id == "" {
		return "", errors.New("cloud api did not return a message id")
	}
	return response.Messages[0].Id, nil
}
