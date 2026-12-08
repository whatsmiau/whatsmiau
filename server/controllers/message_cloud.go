package controllers

import (
	"errors"
	"net/http"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/verbeux-ai/whatsmiau/lib/cloud"
	"github.com/verbeux-ai/whatsmiau/lib/whatsmiau"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/server/dto"
	"github.com/verbeux-ai/whatsmiau/utils"
	"go.mau.fi/whatsmeow/types"
	"go.uber.org/zap"
)

// sendCloudText sends a text through the official Cloud API, keeping the response shape of the QR provider.
func (s *Message) sendCloudText(ctx echo.Context, instance *models.Instance, request *dto.SendTextRequest, jid *types.JID) error {
	if jid.Server != types.DefaultUserServer {
		return utils.HTTPFail(ctx, http.StatusBadRequest, errors.New("unsupported recipient"), "cloud instances can only send to individual numbers")
	}

	replyTo := ""
	if request.Quoted != nil {
		replyTo = request.Quoted.Key.Id
	}

	time.Sleep(time.Millisecond * time.Duration(request.Delay))
	id, err := cloud.SendText(ctx.Request().Context(), instance, jid.User, request.Text, request.LinkPreview, replyTo)
	if err != nil {
		zap.L().Error("cloud.SendText failed", zap.Error(err), zap.String("instance", instance.ID))
		// shortcut: every Meta error maps to 502 until the lib exposes error codes (WHA-4)
		return utils.HTTPFail(ctx, http.StatusBadGateway, err, "failed to send text")
	}

	return ctx.JSON(http.StatusOK, dto.SendTextResponse{
		Key: dto.MessageResponseKey{
			RemoteJid: request.Number,
			FromMe:    true,
			Id:        id,
		},
		Status: "sent",
		Message: dto.SendTextResponseMessage{
			Conversation: request.Text,
		},
		MessageType:      whatsmiau.TextMessageType(false),
		MessageTimestamp: int(time.Now().Unix()),
		InstanceId:       request.InstanceID,
	})
}
