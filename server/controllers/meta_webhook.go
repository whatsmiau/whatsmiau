package controllers

import (
	"errors"
	"net/http"

	"github.com/labstack/echo/v4"
	"github.com/verbeux-ai/whatsapp-business/listener"
	"github.com/verbeux-ai/whatsmiau/lib/whatsmiau"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
	"github.com/verbeux-ai/whatsmiau/utils"
	"go.uber.org/zap"
	"golang.org/x/net/context"
)

type cloudInstanceFinder interface {
	FindByPhoneNumberID(ctx context.Context, phoneNumberID string) (*models.Instance, error)
}

type MetaWebhook struct {
	repo      cloudInstanceFinder
	whatsmiau *whatsmiau.Whatsmiau
}

func NewMetaWebhook(repo cloudInstanceFinder, whatsmiau *whatsmiau.Whatsmiau) *MetaWebhook {
	return &MetaWebhook{repo: repo, whatsmiau: whatsmiau}
}

// Receive godoc
// @Summary      Receive a Meta Cloud API webhook
// @Description  Internal: the Manager verifies Meta's signature and forwards the raw payload here. Text messages become messages.upsert on the instance that owns the phone_number_id.
// @Tags         Webhook
// @Accept       json
// @Produce      json
// @Security     ApiKeyAuth
// @Success      200
// @Failure      400  {object}  utils.HTTPErrorResponse
// @Router       /v1/meta/webhook [post]
func (s *MetaWebhook) Receive(ctx echo.Context) error {
	c := ctx.Request().Context()
	l := listener.NewMessageListener()
	l.OnTextMessage(func(message *listener.TextMessage) error {
		instance, err := s.repo.FindByPhoneNumberID(c, message.ToPhoneNumberId)
		if errors.Is(err, instances.ErrorNotFound) {
			zap.L().Warn("meta webhook for unknown phone number", zap.String("phone_number_id", message.ToPhoneNumberId))
			return nil
		}
		if err != nil {
			return err
		}
		s.whatsmiau.EmitCloudText(instance, message)
		return nil
	})

	// shortcut: no dedupe of Meta retries yet, add a wamid SETNX before more event types land (WHA-6)
	if err := l.ReadBodySync(ctx.Request().Body); err != nil {
		zap.L().Error("failed to process meta webhook", zap.Error(err))
		return utils.HTTPFail(ctx, http.StatusBadRequest, err, "invalid meta webhook payload")
	}
	return ctx.NoContent(http.StatusOK)
}
