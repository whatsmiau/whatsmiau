package controllers

import (
	"context"
	"errors"
	"net/http"

	"github.com/go-playground/validator/v10"
	"github.com/labstack/echo/v4"
	"github.com/verbeux-ai/whatsmiau/interfaces"
	"github.com/verbeux-ai/whatsmiau/lib/whatsmiau"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
	"github.com/verbeux-ai/whatsmiau/server/dto"
	"github.com/verbeux-ai/whatsmiau/utils"
	"go.uber.org/zap"
)

type Webhook struct {
	repo      interfaces.InstanceRepository
	whatsmiau *whatsmiau.Whatsmiau
	validate  *validator.Validate
}

func NewWebhooks(repository interfaces.InstanceRepository, whatsmiau *whatsmiau.Whatsmiau) *Webhook {
	return &Webhook{
		repo:      repository,
		whatsmiau: whatsmiau,
		validate:  validator.New(),
	}
}

// Single-instance webhook operations use literal IDs even when listing supports patterns.
func webhookInstance(ctx context.Context, repo interfaces.InstanceRepository, id string, writing bool) (*models.Instance, error) {
	if r, ok := repo.(*instances.RedisInstance); ok {
		if writing {
			return r.Versioned(ctx, id)
		}
		return r.Exact(ctx, id)
	}
	rows, err := repo.List(ctx, id)
	if err != nil {
		return nil, err
	}
	for n := range rows {
		if rows[n].ID == id {
			return &rows[n], nil
		}
	}
	return nil, instances.ErrorNotFound
}

// Set configures outbound webhook delivery for an instance.
// @Summary Configure an instance webhook
// @Description Enables or updates the outbound webhook target. Call signaling is emitted only when the configured events include CALL; payloads never contain media, SDP, relay data, or call keys.
// @Tags Webhooks
// @Accept json
// @Produce json
// @Security ApiKeyAuth
// @Param instance path string true "Instance ID"
// @Param body body dto.SetWebhookRequest true "Webhook configuration"
// @Success 200 {object} dto.SetWebhookResponse
// @Failure 400 {object} utils.HTTPErrorResponse
// @Failure 401 {object} utils.AuthenticationErrorResponse
// @Failure 404 {object} utils.HTTPErrorResponse
// @Failure 422 {object} utils.HTTPErrorResponse
// @Failure 500 {object} utils.HTTPErrorResponse
// @Router /v1/webhook/set/{instance} [post]
func (s *Webhook) Set(ctx echo.Context) error {
	var request dto.SetWebhookRequest
	if err := ctx.Bind(&request); err != nil {
		return utils.HTTPFail(ctx, http.StatusUnprocessableEntity, err, "failed to bind request body")
	}

	if err := s.validate.Struct(&request); err != nil {
		return utils.HTTPFail(ctx, http.StatusBadRequest, err, "invalid request body")
	}

	c := ctx.Request().Context()

	stored, err := webhookInstance(c, s.repo, request.InstanceID, true)
	if errors.Is(err, instances.ErrorNotFound) {
		return utils.HTTPFail(ctx, http.StatusNotFound, err, "instance not found")
	}
	if err != nil {
		zap.L().Error("failed to list instances", zap.Error(err))
		return utils.HTTPFail(ctx, http.StatusInternalServerError, err, "failed to update webhook")
	}

	effectiveURL := stored.Webhook.Url
	if request.Webhook.URL != "" {
		effectiveURL = request.Webhook.URL
	}
	effectiveHeaders := stored.Webhook.Headers
	if request.Webhook.Headers != nil {
		effectiveHeaders = request.Webhook.Headers
	}

	if err := validateWebhookHeaders(effectiveHeaders); err != nil {
		return utils.HTTPFail(ctx, http.StatusBadRequest, err, err.Error())
	}
	if err := validateWebhookHeaderTransport(effectiveURL, effectiveHeaders); err != nil {
		return utils.HTTPFail(ctx, http.StatusBadRequest, err, err.Error())
	}

	instance, err := s.repo.Update(c, request.InstanceID, &models.Instance{
		ID:         request.InstanceID,
		Generation: stored.Generation,
		Webhook: models.InstanceWebhook{
			Enabled: request.Webhook.Enabled,
			Url:     request.Webhook.URL,
			Base64:  request.Webhook.Base64,
			Headers: request.Webhook.Headers,
			Events:  request.Webhook.Events,
		},
	})
	if err != nil {
		if errors.Is(err, instances.ErrInstanceReplaced) {
			return utils.HTTPFail(ctx, http.StatusConflict, err, "instance changed")
		}
		if errors.Is(err, instances.ErrorNotFound) {
			return utils.HTTPFail(ctx, http.StatusNotFound, err, "instance not found")
		}
		zap.L().Error("failed to update webhook", zap.Error(err))
		return utils.HTTPFail(ctx, http.StatusInternalServerError, err, "failed to update webhook")
	}

	return ctx.JSON(http.StatusOK, dto.SetWebhookResponse{
		Webhook: &instance.Webhook,
	})
}

// Find returns the current outbound webhook configuration for an instance.
// @Summary Get an instance webhook
// @Tags Webhooks
// @Produce json
// @Security ApiKeyAuth
// @Param instance path string true "Instance ID"
// @Success 200 {object} dto.FindWebhookResponse
// @Failure 400 {object} utils.HTTPErrorResponse
// @Failure 401 {object} utils.AuthenticationErrorResponse
// @Failure 404 {object} utils.HTTPErrorResponse
// @Failure 422 {object} utils.HTTPErrorResponse
// @Failure 500 {object} utils.HTTPErrorResponse
// @Router /v1/webhook/find/{instance} [get]
func (s *Webhook) Find(ctx echo.Context) error {
	var request dto.FindWebhookRequest
	if err := ctx.Bind(&request); err != nil {
		return utils.HTTPFail(ctx, http.StatusUnprocessableEntity, err, "failed to bind request body")
	}

	if err := s.validate.Struct(&request); err != nil {
		return utils.HTTPFail(ctx, http.StatusBadRequest, err, "invalid request body")
	}

	c := ctx.Request().Context()
	result, err := webhookInstance(c, s.repo, request.InstanceID, false)
	if errors.Is(err, instances.ErrorNotFound) {
		return utils.HTTPFail(ctx, http.StatusNotFound, err, "instance not found")
	}
	if err != nil {
		zap.L().Error("failed to list instances", zap.Error(err))
		return utils.HTTPFail(ctx, http.StatusInternalServerError, err, "failed to get instance")
	}

	return ctx.JSON(http.StatusOK, dto.FindWebhookResponse{
		Webhook: &result.Webhook,
	})
}
