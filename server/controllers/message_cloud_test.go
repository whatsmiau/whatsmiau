package controllers

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/lib/secret"
	"github.com/verbeux-ai/whatsmiau/lib/whatsmiau"
	"github.com/verbeux-ai/whatsmiau/models"
)

type graphCall struct {
	path, auth string
	body       map[string]any
}

// fakeGraph answers like POST /{phone-number-id}/messages and records what it received.
func fakeGraph(t *testing.T, status int, response string) *[]graphCall {
	t.Helper()
	calls := &[]graphCall{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		*calls = append(*calls, graphCall{path: r.URL.Path, auth: r.Header.Get("Authorization"), body: body})
		w.WriteHeader(status)
		_, _ = w.Write([]byte(response))
	}))
	t.Cleanup(server.Close)
	previous := env.Env.MetaGraphURL
	env.Env.MetaGraphURL = server.URL + "/v25.0"
	t.Cleanup(func() { env.Env.MetaGraphURL = previous })
	return calls
}

func serveCloudSendText(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	key := withCloudKey(t)
	sealed, err := secret.Seal(key, "EAAG-secret")
	if err != nil {
		t.Fatal(err)
	}

	cache := xsync.NewMap[string, models.Instance]()
	cache.Store("oficial", models.Instance{
		ID:       "oficial",
		Provider: models.ProviderCloud,
		Cloud:    &models.InstanceCloud{WabaID: "w1", PhoneNumberID: "p1", AccessToken: sealed},
	})
	core := &whatsmiau.Whatsmiau{}
	setUnexportedField(t, core, "instanceCache", reflect.ValueOf(cache))

	app := echo.New()
	app.POST("/v1/message/sendText/:instance", NewMessages(nil, core).SendText)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/message/sendText/oficial", strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	app.ServeHTTP(rec, req)
	return rec
}

func TestSendTextOnCloudInstanceCallsGraphAPI(t *testing.T) {
	calls := fakeGraph(t, http.StatusOK, `{"messaging_product":"whatsapp","messages":[{"id":"wamid.ABC"}]}`)

	rec := serveCloudSendText(t, `{"number":"5585999999999","text":"oi","quoted":{"key":{"id":"wamid.PREV"}}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"id":"wamid.ABC"`) || !strings.Contains(rec.Body.String(), `"conversation":"oi"`) {
		t.Fatalf("response = %s", rec.Body.String())
	}

	if len(*calls) != 1 {
		t.Fatalf("graph calls = %d, want 1", len(*calls))
	}
	call := (*calls)[0]
	if call.path != "/v25.0/p1/messages" || call.auth != "Bearer EAAG-secret" {
		t.Fatalf("graph call path=%q auth=%q", call.path, call.auth)
	}
	if call.body["to"] != "5585999999999" || call.body["type"] != "text" {
		t.Fatalf("graph body = %v", call.body)
	}
	if text, _ := call.body["text"].(map[string]any); text["body"] != "oi" {
		t.Fatalf("graph text = %v", call.body["text"])
	}
	if context, _ := call.body["context"].(map[string]any); context["message_id"] != "wamid.PREV" {
		t.Fatalf("graph reply context = %v", call.body["context"])
	}
}

func TestSendTextOnCloudInstanceRejectsGroups(t *testing.T) {
	calls := fakeGraph(t, http.StatusOK, `{}`)
	rec := serveCloudSendText(t, `{"number":"120363000000000000@g.us","text":"oi"}`)
	if rec.Code != http.StatusBadRequest || len(*calls) != 0 {
		t.Fatalf("status = %d, graph calls = %d", rec.Code, len(*calls))
	}
}

func TestSendTextOnCloudInstanceReportsMetaErrors(t *testing.T) {
	fakeGraph(t, http.StatusBadRequest, `{"error":{"message":"Re-engagement message","code":131047}}`)
	rec := serveCloudSendText(t, `{"number":"5585999999999","text":"oi"}`)
	if rec.Code != http.StatusBadGateway || !strings.Contains(rec.Body.String(), "Re-engagement message") {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
}
