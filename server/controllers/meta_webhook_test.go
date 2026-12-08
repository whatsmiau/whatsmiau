package controllers

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/labstack/echo/v4"
	"github.com/verbeux-ai/whatsmiau/lib/whatsmiau"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
	"golang.org/x/net/context"
)

type stubCloudFinder map[string]*models.Instance

func (f stubCloudFinder) FindByPhoneNumberID(_ context.Context, id string) (*models.Instance, error) {
	if instance, ok := f[id]; ok {
		return instance, nil
	}
	return nil, instances.ErrorNotFound
}

// A real Cloud API "messages" notification for a text message.
const metaTextPayload = `{"object":"whatsapp_business_account","entry":[{"id":"w1","changes":[{"field":"messages","value":{
"messaging_product":"whatsapp","metadata":{"display_phone_number":"15556437472","phone_number_id":"%s"},
"contacts":[{"profile":{"name":"Ana"},"wa_id":"5585999999999"}],
"messages":[{"from":"5585999999999","id":"wamid.IN","timestamp":"1765200000","type":"text","text":{"body":"olá"}}]}}]}]}`

func serveMetaWebhook(t *testing.T, finder stubCloudFinder, body string) (*httptest.ResponseRecorder, reflect.Value) {
	t.Helper()
	core := &whatsmiau.Whatsmiau{}
	field := reflect.ValueOf(core).Elem().FieldByName("emitter")
	emitter := reflect.MakeChan(field.Type(), 1)
	setUnexportedField(t, core, "emitter", emitter)

	app := echo.New()
	app.POST("/v1/meta/webhook", NewMetaWebhook(finder, core).Receive)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/meta/webhook", strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	app.ServeHTTP(rec, req)
	return rec, emitter
}

func emittedData(t *testing.T, emitter reflect.Value) any {
	t.Helper()
	value, ok := emitter.TryRecv()
	if !ok {
		t.Fatal("no event emitted")
	}
	copyValue := reflect.New(value.Type()).Elem()
	copyValue.Set(value)
	data := copyValue.FieldByName("data")
	return reflect.NewAt(data.Type(), unsafe.Pointer(data.UnsafeAddr())).Elem().Interface()
}

func TestMetaWebhookEmitsTextToTheOwningInstance(t *testing.T) {
	finder := stubCloudFinder{"p1": {ID: "oficial", Provider: models.ProviderCloud, Webhook: models.InstanceWebhook{Url: "https://hook.test", Events: []string{"MESSAGES_UPSERT"}}}}
	rec, emitter := serveMetaWebhook(t, finder, strings.Replace(metaTextPayload, "%s", "p1", 1))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	event, ok := emittedData(t, emitter).(*whatsmiau.WookEvent[whatsmiau.WookMessageData])
	if !ok || event.Instance != "oficial" || event.Data.Key.RemoteJid != "5585999999999@s.whatsapp.net" ||
		event.Data.Key.Id != "wamid.IN" || event.Data.Message.Conversation != "olá" || event.Data.PushName != "Ana" {
		t.Fatalf("unexpected event %+v", event)
	}
}

func TestMetaWebhookIgnoresUnknownNumbers(t *testing.T) {
	rec, emitter := serveMetaWebhook(t, stubCloudFinder{}, strings.Replace(metaTextPayload, "%s", "unknown", 1))
	if rec.Code != http.StatusOK || emitter.Len() != 0 {
		t.Fatalf("status = %d, emitted = %d", rec.Code, emitter.Len())
	}
}

func TestMetaWebhookRejectsInvalidPayload(t *testing.T) {
	rec, _ := serveMetaWebhook(t, stubCloudFinder{}, `not json`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", rec.Code)
	}
}
