package utils

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

func TestHTTPFailKeepsLegacyProtocolErrorMessage(t *testing.T) {
	const jid = "15550101005@s.whatsapp.net"
	offline := whatsmeow.ErrNotConnected
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"recipient unavailable", fmt.Errorf("failed to resolve LID for PN %s: %w", jid, fmt.Errorf("%w: USync returned no LID for %s", whatsmeow.ErrRecipientNotOnWhatsApp, jid)), "recipient is not on WhatsApp: no LID found for " + jid + " from server"},
		{"session cache", fmt.Errorf("failed to prefetch sessions: %w", fmt.Errorf("failed to prefetch sessions: %w", offline)), "failed to check which sessions exist: failed to prefetch sessions: websocket not connected"},
		{"upload response read", fmt.Errorf("failed to upload image: %w", fmt.Errorf("failed to read upload response: %w", context.DeadlineExceeded)), "failed to upload image: failed to parse upload response: context deadline exceeded"},
		{"malformed upload response", errors.New("failed to parse upload response: malformed JSON"), "failed to parse upload response: malformed JSON"},
		{"outgoing message marshal", fmt.Errorf("failed to marshal message for retry cache: %w", errors.New("invalid UTF-8")), "failed to marshal message: invalid UTF-8"},
		{"WhatsApp rejection", fmt.Errorf("%w 403", whatsmeow.ErrServerReturnedError), "server returned error 403"},
		{"ack timeout", whatsmeow.ErrMessageTimedOut, "timed out waiting for message send response"},
		{"delivery unknown", whatsmeow.ErrMessageDeliveryUnknown, "message delivery outcome is unknown"},
		{"new unclassified failure", store.ErrSessionCacheInvalidated, "session cache was invalidated by an identity reset"},
		{"unrelated text", errors.New("failed to read upload response: plain text"), "failed to read upload response: plain text"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			checkErrorResponse(t, tc.err, tc.want)
		})
	}
}

func TestHTTPFailPreservesRealRecipientResolutionErrors(t *testing.T) {
	recipient := types.NewJID("15550101005", types.DefaultUserServer)
	sender := types.NewJID("15550101006", types.DefaultUserServer)
	for _, tc := range []struct {
		name       string
		cacheError error
		wantCause  error
		want       string
	}{
		{"cache lookup", errors.New("store unavailable"), nil, "failed to get LID for PN " + recipient.String() + ": store unavailable"},
		{"USync lookup", nil, whatsmeow.ErrNotConnected, "failed to get user info for " + recipient.String() + " to fill LID cache: failed to send usync query: websocket not connected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			device := &store.Device{ID: &sender}
			device.SetAllStores(&store.NoopStore{Error: tc.cacheError})
			device.LIDs = &store.NoopStore{Error: tc.cacheError}
			cli := whatsmeow.NewClient(device, nil)
			_, err := cli.SendMessage(t.Context(), recipient, &waE2E.Message{Conversation: new("fixture")})
			wantCause := tc.wantCause
			if tc.cacheError != nil {
				wantCause = tc.cacheError
			}
			if !errors.Is(err, wantCause) {
				t.Fatalf("error = %v, want cause %v", err, wantCause)
			}
			checkErrorResponse(t, err, tc.want)
		})
	}
}

func checkErrorResponse(t *testing.T, err error, message string) {
	t.Helper()
	e := echo.New()
	rec := httptest.NewRecorder()
	if err := HTTPFail(e.NewContext(httptest.NewRequest(http.MethodPost, "/", nil), rec), http.StatusInternalServerError, err, "failed to send text"); err != nil {
		t.Fatal(err)
	}
	var body struct {
		Error        json.RawMessage `json:"error"`
		Message      string          `json:"message"`
		ErrorMessage string          `json:"errorMessage"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusInternalServerError || body.Message != "failed to send text" || body.ErrorMessage != message || string(body.Error) != "{}" {
		t.Fatalf("response = %d %s, expected legacy errorMessage %q", rec.Code, rec.Body.String(), message)
	}
}
