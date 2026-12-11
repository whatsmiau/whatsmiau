package whatsmiau

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestWebhookLogDestination(t *testing.T) {
	tests := map[string]string{
		"https://api.example.test/internal/webhook?apikey=SECRET":        "https://api.example.test",
		"https://discord.example.test/api/webhooks/123/SECRET_PATH":      "https://discord.example.test",
		"https://user:SECRET@hooks.example.test/path?a=1&token=SECRET#f": "https://hooks.example.test",
		"HTTP://hooks.example.test:8080/SECRET":                          "http://hooks.example.test:8080",
		"https://[::1]:8443/SECRET":                                      "https://[::1]:8443",
		"http://[::1]:namedport/SECRET":                                  invalidWebhookLogDestination,
		"ftp://hooks.example.test/SECRET":                                invalidWebhookLogDestination,
		"mailto:SECRET@example.test":                                     invalidWebhookLogDestination,
		"/relative/SECRET":                                               invalidWebhookLogDestination,
		"":                                                               invalidWebhookLogDestination,
	}
	for input, want := range tests {
		if got := webhookLogDestination(input); got != want {
			t.Errorf("webhookLogDestination(%q) = %q, want %q", input, got, want)
		}
	}
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout SECRET" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestWebhookErrorKind(t *testing.T) {
	wrap := func(err error) error {
		return &url.Error{Op: "Post", URL: "https://hooks.example.test/SECRET", Err: err}
	}
	tests := []struct {
		err  error
		want string
	}{
		{nil, ""},
		{wrap(errWebhookRedirect), "redirect_refused"},
		{wrap(errTooManyWebhookRedirects), "too_many_redirects"},
		{wrap(context.DeadlineExceeded), "timeout"},
		{wrap(context.Canceled), "canceled"},
		{wrap(&net.DNSError{Err: "no such host", Name: "SECRET.example.test"}), "dns"},
		{wrap(&net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}), "connection_refused"},
		{wrap(&net.OpError{Op: "read", Err: syscall.ECONNRESET}), "connection_reset"},
		{wrap(io.EOF), "connection_closed"},
		{wrap(x509.UnknownAuthorityError{}), "tls"},
		{wrap(timeoutError{}), "timeout"},
		{wrap(fmt.Errorf("failed to parse Location header %q: bad", "https://x:SECRET/")), "invalid_redirect"},
		{wrap(errors.New("SECRET something else")), "other"},
	}
	for _, test := range tests {
		if got := webhookErrorKind(test.err); got != test.want {
			t.Errorf("webhookErrorKind(%v) = %q, want %q", test.err, got, test.want)
		}
	}
}

const (
	logTestQuerySecret  = "SYNTHETIC_QUERY_SECRET"
	logTestPathSecret   = "SYNTHETIC_PATH_SECRET"
	logTestHeaderSecret = "SYNTHETIC_HEADER_SECRET"
	logTestUserSecret   = "SYNTHETIC_USER_SECRET"
)

func captureWebhookLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var output bytes.Buffer
	logger := zap.New(zapcore.NewCore(
		zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()),
		zapcore.AddSync(&output), zap.DebugLevel,
	))
	t.Cleanup(zap.ReplaceGlobals(logger))
	return &output
}

func parseWebhookLogs(t *testing.T, output *bytes.Buffer) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(output.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid log line %q: %v", line, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func assertNoWebhookSecrets(t *testing.T, output *bytes.Buffer) {
	t.Helper()
	logs := output.String()
	for _, secret := range []string{logTestQuerySecret, logTestPathSecret, logTestHeaderSecret, logTestUserSecret} {
		if strings.Contains(logs, secret) {
			t.Fatalf("delivery logs leaked %s:\n%s", secret, logs)
		}
	}
}

// echoHandler mimics a receiver whose error pages include request diagnostics.
func echoHandler(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, "debug: url=%s auth=%s", r.URL.String(), r.Header.Get("Authorization"))
	}
}

func newWebhookLogTestService(server *httptest.Server) *Whatsmiau {
	client := server.Client()
	client.Timeout = 2 * time.Second
	client.CheckRedirect = rejectWebhookRedirect
	return &Whatsmiau{webhookClient: client}
}

func TestDoEmitDeliversOriginalURLAndHeaders(t *testing.T) {
	output := captureWebhookLogs(t)
	var gotPath, gotQuery, gotAuth string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotQuery, gotAuth = r.URL.Path, r.URL.Query().Get("apikey"), r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	service := newWebhookLogTestService(server)
	target := server.URL + "/hooks/" + logTestPathSecret + "?apikey=" + logTestQuerySecret
	success, retry := service.doEmit([]byte(`{}`), target, map[string]string{"Authorization": "Bearer " + logTestHeaderSecret})

	if !success || retry {
		t.Fatalf("doEmit() = (%v, %v), want (true, false)", success, retry)
	}
	if gotPath != "/hooks/"+logTestPathSecret || gotQuery != logTestQuerySecret || gotAuth != "Bearer "+logTestHeaderSecret {
		t.Fatalf("receiver got path=%q query=%q auth=%q", gotPath, gotQuery, gotAuth)
	}
	assertNoWebhookSecrets(t, output)
}

func TestDoEmitFailureLogsOmitCredentials(t *testing.T) {
	other := httptest.NewTLSServer(echoHandler(http.StatusOK))
	defer other.Close()

	mux := http.NewServeMux()
	mux.Handle("/unauthorized/", echoHandler(http.StatusUnauthorized))
	mux.Handle("/unavailable/", echoHandler(http.StatusServiceUnavailable))
	mux.HandleFunc("/bad-redirect/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://redirect.example.test:"+logTestQuerySecret+"/")
		w.WriteHeader(http.StatusFound)
	})
	mux.HandleFunc("/cross-origin/", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/"+logTestPathSecret+"?apikey="+logTestQuerySecret, http.StatusTemporaryRedirect)
	})
	server := httptest.NewTLSServer(mux)
	defer server.Close()

	closed := httptest.NewTLSServer(http.NotFoundHandler())
	closedURL := closed.URL
	closed.Close()

	headers := map[string]string{"Authorization": "Bearer " + logTestHeaderSecret}
	suffix := "/" + logTestPathSecret + "?apikey=" + logTestQuerySecret + "#" + logTestUserSecret
	userinfo := strings.Replace(server.URL, "https://", "https://user:"+logTestUserSecret+"@", 1)

	tests := []struct {
		name      string
		url       string
		headers   map[string]string
		success   bool
		retry     bool
		message   string
		errorKind string
		status    float64
	}{
		{"401 echoing credentials", userinfo + "/unauthorized" + suffix, headers, false, false, "webhook returned client error", "", 401},
		{"503 echoing credentials", server.URL + "/unavailable" + suffix, headers, false, true, "webhook returned server error", "", 503},
		{"malformed redirect location", server.URL + "/bad-redirect" + suffix, nil, false, true, "failed to send webhook", "invalid_redirect", 0},
		{"cross-origin redirect with headers", server.URL + "/cross-origin" + suffix, headers, false, false, "refused webhook redirect for credentialed delivery", "redirect_refused", 0},
		{"transport failure", closedURL + suffix, nil, false, true, "failed to send webhook", "connection_refused", 0},
		{"request build failure", "https://[::1]:namedport" + suffix, nil, false, false, "failed to create request", "invalid_url", 0},
		{"headers over plain http", "http://hooks.example.test" + suffix, headers, false, false, "refusing to deliver webhook headers over a non-https url", "", 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			output := captureWebhookLogs(t)
			service := newWebhookLogTestService(server)

			success, retry := service.doEmit([]byte(`{}`), test.url, test.headers)
			if success != test.success || retry != test.retry {
				t.Fatalf("doEmit() = (%v, %v), want (%v, %v)", success, retry, test.success, test.retry)
			}
			assertNoWebhookSecrets(t, output)

			entries := parseWebhookLogs(t, output)
			if len(entries) != 1 {
				t.Fatalf("expected one log entry, got %d:\n%s", len(entries), output)
			}
			entry := entries[0]
			if entry["msg"] != test.message {
				t.Errorf("msg = %v, want %q", entry["msg"], test.message)
			}
			if test.errorKind != "" && entry["error_kind"] != test.errorKind {
				t.Errorf("error_kind = %v, want %q", entry["error_kind"], test.errorKind)
			}
			if test.status != 0 && entry["status"] != test.status {
				t.Errorf("status = %v, want %v", entry["status"], test.status)
			}
			if _, ok := entry["response"]; ok {
				t.Errorf("response body must not be logged: %v", entry["response"])
			}
			if _, ok := entry["error"]; ok {
				t.Errorf("raw error must not be logged: %v", entry["error"])
			}
			if test.message != "failed to create request" {
				if want := webhookLogDestination(test.url); entry["url"] != want {
					t.Errorf("url = %v, want %q", entry["url"], want)
				}
			}
		})
	}
}
