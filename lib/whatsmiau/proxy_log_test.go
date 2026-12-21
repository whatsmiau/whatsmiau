package whatsmiau

import (
	"strings"
	"testing"

	"github.com/verbeux-ai/whatsmiau/models"
	"go.mau.fi/whatsmeow"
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
