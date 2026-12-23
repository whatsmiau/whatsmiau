package whatsmiau

import (
	"strings"
	"testing"

	"github.com/polymorfa/hypermeow"
	"github.com/verbeux-ai/whatsmiau/models"
)

func TestConfigProxyLogOmitsCredentials(t *testing.T) {
	output := captureWebhookLogs(t)
	const secret = "SYNTHETIC_PROXY_SECRET"

	// An invalid host makes url.Parse fail, and its error embeds the whole URL.
	configProxy(&whatsmeow.Client{}, "inst", models.InstanceProxy{
		ProxyProtocol: "http",
		ProxyUsername: "SYNTHETIC_PROXY_USER",
		ProxyPassword: secret,
		ProxyHost:     "bad host",
		ProxyPort:     "8080",
	})

	entries := parseWebhookLogs(t, output)
	if len(entries) != 1 || entries[0]["msg"] != "failed to set proxy address" {
		t.Fatalf("expected one proxy failure log, got %v", entries)
	}
	if entries[0]["proxyHost"] != "bad host" || entries[0]["error"] == "" {
		t.Fatalf("log lost the details needed to debug: %v", entries[0])
	}
	if strings.Contains(output.String(), secret) || strings.Contains(output.String(), "SYNTHETIC_PROXY_USER") {
		t.Fatalf("log leaks proxy credentials: %s", output.String())
	}
}

func TestConfigProxyLogOmitsAnInvalidEscapeInThePassword(t *testing.T) {
	output := captureWebhookLogs(t)

	// url.Parse quotes an invalid escape, here the last three characters of
	// the password.
	configProxy(&whatsmeow.Client{}, "inst", models.InstanceProxy{
		ProxyProtocol: "http",
		ProxyUsername: "SYNTHETIC_PROXY_USER",
		ProxyPassword: "SYNTHETIC%zq",
		ProxyHost:     "proxy.example",
		ProxyPort:     "8080",
	})

	entries := parseWebhookLogs(t, output)
	if len(entries) != 1 || entries[0]["error"] != "invalid URL escape" {
		t.Fatalf("expected one proxy failure log with a generic reason, got %v", entries)
	}
	if strings.Contains(output.String(), "%zq") || strings.Contains(output.String(), "SYNTHETIC") {
		t.Fatalf("log leaks part of the proxy credentials: %s", output.String())
	}
}

// A "/", "?" or "#" in the password ends the host early: url.Parse then reads
// the start of the password as a port and quotes it.
func TestConfigProxyLogOmitsAPasswordReadAsAPort(t *testing.T) {
	for _, separator := range []string{"/", "?", "#"} {
		t.Run(separator, func(t *testing.T) {
			output := captureWebhookLogs(t)
			configProxy(&whatsmeow.Client{}, "inst", models.InstanceProxy{
				ProxyProtocol: "http",
				ProxyUsername: "SYNTHETIC_PROXY_USER",
				ProxyPassword: "SYNTHETIC" + separator + "rest",
				ProxyHost:     "proxy.example",
				ProxyPort:     "8080",
			})

			entries := parseWebhookLogs(t, output)
			if len(entries) != 1 || entries[0]["error"] != "malformed URL" {
				t.Fatalf("expected one proxy failure log with a generic reason, got %v", entries)
			}
			if strings.Contains(output.String(), "SYNTHETIC") || strings.Contains(output.String(), "rest") {
				t.Fatalf("log leaks part of the proxy credentials: %s", output.String())
			}
		})
	}
}

func TestProxyURLErrorReasonKeepsSchemeErrors(t *testing.T) {
	client := &whatsmeow.Client{}
	err := client.SetProxyAddress("ftp://SYNTHETIC_PROXY_USER:SYNTHETIC_PROXY_SECRET@proxy.example:21")
	if err == nil {
		t.Fatal("expected an unsupported scheme error")
	}
	reason := ProxyURLErrorReason(err)
	if !strings.Contains(reason, "ftp") || strings.Contains(reason, "SYNTHETIC") {
		t.Fatalf("reason = %q, want the scheme and no credentials", reason)
	}
}
