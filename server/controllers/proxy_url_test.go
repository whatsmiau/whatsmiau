package controllers

import (
	"net/http"
	"strings"
	"testing"

	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/models"
)

const (
	proxyURLTestUser   = "SYNTHETIC_PROXY_USER"
	proxyURLTestSecret = "SYNTHETIC_PROXY_SECRET"
)

var invalidProxyURLs = map[string]string{
	"missing scheme":  proxyURLTestUser + ":" + proxyURLTestSecret + "@proxy.example:8080",
	"invalid escape":  "http://" + proxyURLTestUser + ":" + proxyURLTestSecret + "%zq@proxy.example:8080",
	"invalid host":    "http://" + proxyURLTestUser + ":" + proxyURLTestSecret + "@bad host:8080",
	"invalid port":    "http://" + proxyURLTestUser + ":" + proxyURLTestSecret + "@proxy.example:port",
	"missing port":    "http://" + proxyURLTestUser + ":" + proxyURLTestSecret + "@proxy.example",
	"control in user": "http://" + proxyURLTestUser + "\n:" + proxyURLTestSecret + "@proxy.example:8080",
	"slash in secret": "http://" + proxyURLTestUser + ":" + proxyURLTestSecret + "/x@proxy.example:8080",
	"query in secret": "http://" + proxyURLTestUser + ":" + proxyURLTestSecret + "?x@proxy.example:8080",
	"hash in secret":  "http://" + proxyURLTestUser + ":" + proxyURLTestSecret + "#x@proxy.example:8080",
	"colons in host":  "http://" + proxyURLTestUser + ":" + proxyURLTestSecret + ":12/x@proxy.example:8080",
}

func assertNoProxyCredentials(t *testing.T, text string) {
	t.Helper()
	for _, part := range []string{proxyURLTestUser, proxyURLTestSecret, "%zq"} {
		if strings.Contains(text, part) {
			t.Fatalf("text quotes the proxy credentials (%q): %s", part, text)
		}
	}
}

func TestParseProxyURLErrorsDoNotQuoteTheURL(t *testing.T) {
	for name, proxyURL := range invalidProxyURLs {
		t.Run(name, func(t *testing.T) {
			_, err := parseProxyURL(proxyURL)
			if err == nil {
				t.Fatal("expected an error")
			}
			assertNoProxyCredentials(t, err.Error())
		})
	}
}

func TestParseProxyURLStillReadsAValidURL(t *testing.T) {
	proxy, err := parseProxyURL("http://" + proxyURLTestUser + ":" + proxyURLTestSecret + "@proxy.example:8080")
	if err != nil {
		t.Fatal(err)
	}
	want := models.InstanceProxy{ProxyHost: "proxy.example", ProxyPort: "8080", ProxyProtocol: "HTTP", ProxyUsername: proxyURLTestUser, ProxyPassword: proxyURLTestSecret}
	if *proxy != want {
		t.Fatalf("proxy = %+v, want %+v", *proxy, want)
	}
}

// A malformed entry in PROXY_ADDRESSES must not reach the client that tried
// to create an instance.
func TestCreateInstanceWithAnInvalidEnvProxyDoesNotAnswerItsCredentials(t *testing.T) {
	previous := env.Env.ProxyAddresses
	t.Cleanup(func() { env.Env.ProxyAddresses = previous })

	for name, proxyURL := range invalidProxyURLs {
		t.Run(name, func(t *testing.T) {
			env.Env.ProxyAddresses = []string{proxyURL}
			rec := serveInstanceCreate(t, newInMemoryInstanceRepo(), `{"instanceName":"inst"}`)
			if rec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusUnprocessableEntity, rec.Body.String())
			}
			assertNoProxyCredentials(t, rec.Body.String())
		})
	}
}
