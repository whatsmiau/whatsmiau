package whatsmiau

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"
	"syscall"
)

const invalidWebhookLogDestination = "[invalid webhook destination]"

func webhookLogDestination(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return invalidWebhookLogDestination
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return invalidWebhookLogDestination
	}
	return scheme + "://" + u.Host
}

func webhookErrorKind(err error) string {
	var (
		dnsErr      *net.DNSError
		netErr      net.Error
		urlErr      *url.Error
		verifyErr   *tls.CertificateVerificationError
		authErr     x509.UnknownAuthorityError
		hostErr     x509.HostnameError
		invalidCert x509.CertificateInvalidError
		recordErr   tls.RecordHeaderError
	)
	switch {
	case err == nil:
		return ""
	case errors.Is(err, errWebhookRedirect):
		return "redirect_refused"
	case errors.Is(err, errTooManyWebhookRedirects):
		return "too_many_redirects"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.As(err, &dnsErr):
		return "dns"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection_refused"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection_reset"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "connection_closed"
	case errors.As(err, &verifyErr), errors.As(err, &authErr), errors.As(err, &hostErr),
		errors.As(err, &invalidCert), errors.As(err, &recordErr):
		return "tls"
	case errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case errors.As(err, &urlErr) && urlErr.Err != nil &&
		strings.HasPrefix(urlErr.Err.Error(), "failed to parse Location header"):
		return "invalid_redirect"
	default:
		return "other"
	}
}
