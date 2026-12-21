package whatsmiau

import (
	"net/url"
	"strings"
	"testing"

	"github.com/verbeux-ai/whatsmiau/models"
	"go.mau.fi/whatsmeow"
)

func TestMountProxyUrlKeepsPlainCredentialsUnchanged(t *testing.T) {
	cases := []struct {
		proxy models.InstanceProxy
		want  string
	}{
		{models.InstanceProxy{ProxyProtocol: "http", ProxyUsername: "user", ProxyPassword: "pass", ProxyHost: "proxy.example", ProxyPort: "8080"}, "http://user:pass@proxy.example:8080"},
		{models.InstanceProxy{ProxyProtocol: "socks5", ProxyUsername: "user-1", ProxyPassword: "Abc_123.x~y", ProxyHost: "10.0.0.1", ProxyPort: "1080"}, "socks5://user-1:Abc_123.x~y@10.0.0.1:1080"},
		// Without credentials the URL still carries an empty userinfo, as before.
		{models.InstanceProxy{ProxyProtocol: "http", ProxyHost: "proxy.example", ProxyPort: "8080"}, "http://:@proxy.example:8080"},
	}
	for _, tc := range cases {
		if got := mountProxyUrl(tc.proxy); got != tc.want {
			t.Errorf("mountProxyUrl(%+v) = %q, want %q", tc.proxy, got, tc.want)
		}
	}
}

func TestMountProxyUrlEscapesCredentials(t *testing.T) {
	proxy := models.InstanceProxy{
		ProxyProtocol: "HTTP",
		ProxyUsername: "us@r:name/x",
		ProxyPassword: "p@ss:w/rd?q#f%41 +",
		ProxyHost:     "proxy.example",
		ProxyPort:     "4443",
	}

	parsed, err := url.Parse(mountProxyUrl(proxy))
	if err != nil {
		t.Fatalf("mounted URL does not parse: %v", err)
	}
	password, _ := parsed.User.Password()
	if parsed.User.Username() != proxy.ProxyUsername || password != proxy.ProxyPassword {
		t.Fatalf("credentials changed in the URL: user=%q password=%q", parsed.User.Username(), password)
	}
	if parsed.Scheme != "http" || parsed.Hostname() != "proxy.example" || parsed.Port() != "4443" {
		t.Fatalf("endpoint changed in the URL: scheme=%q host=%q port=%q", parsed.Scheme, parsed.Hostname(), parsed.Port())
	}
}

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
