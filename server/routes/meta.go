package routes

import (
	"github.com/labstack/echo/v4"
	"github.com/verbeux-ai/whatsmiau/lib/whatsmiau"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
	"github.com/verbeux-ai/whatsmiau/server/controllers"
	"github.com/verbeux-ai/whatsmiau/services"
)

func Meta(group *echo.Group) {
	controller := controllers.NewMetaWebhook(instances.NewRedis(services.Redis()), whatsmiau.Get())
	group.POST("/webhook", controller.Receive)
}
