package controllers

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/polymorfa/hypermeow/types"
	"github.com/verbeux-ai/whatsmiau/lib/whatsmiau"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/server/dto"
)

func numberToJid(number string) (*types.JID, error) {
	splitNumber := strings.Split(number, "@")
	if len(splitNumber) != 2 {
		number += "@s.whatsapp.net"
	}

	// E.164 numbers are 8-15 digits including the country code. The previous
	// "< 12" bound only fit Brazilian numbers (55 + DDD + 8/9 = 12-13 digits)
	// and wrongly rejected valid shorter international numbers that already
	// carry their country prefix, e.g. US +1 (11 digits) and Spain +34 (11).
	if len(splitNumber[0]) < 8 {
		return nil, fmt.Errorf("invalid jid, put country prefix")
	}

	jid, err := types.ParseJID(number)
	if err != nil {
		return nil, fmt.Errorf("invalid jid (number)")
	}

	return &jid, nil
}

// revokeChatJid parses the chat of a message to revoke. "status@broadcast" is
// the chat of the instance's own status updates (POST /message/sendStatus); it
// is not a phone number, so numberToJid would refuse it.
func revokeChatJid(remoteJid string) (*types.JID, error) {
	if strings.EqualFold(strings.TrimSpace(remoteJid), types.StatusBroadcastJID.String()) {
		jid := types.StatusBroadcastJID
		return &jid, nil
	}
	return numberToJid(remoteJid)
}

// groupStatusRevokeError tells why a deleteMessageForEveryone request with groupStatus set is
// invalid, or returns "" when it is valid: only the instance's own group status updates can be
// deleted, so remoteJid must be the group and fromMe true.
func groupStatusRevokeError(remoteJid types.JID, fromMe bool) string {
	if remoteJid.Server != types.GroupServer {
		return "groupStatus requires remoteJid to be the group (…@g.us)"
	}
	if !fromMe {
		return "only your own group status updates can be deleted (fromMe must be true)"
	}
	return ""
}

func parseGroupJID(input string) (*types.JID, error) {
	if input == "" {
		return nil, fmt.Errorf("group jid is required")
	}

	if !strings.Contains(input, "@") {
		input += "@" + types.GroupServer
	}

	jid, err := types.ParseJID(input)
	if err != nil {
		return nil, fmt.Errorf("invalid group jid: %w", err)
	}

	if jid.Server != types.GroupServer {
		return nil, fmt.Errorf("not a group jid: %s", jid.String())
	}

	return &jid, nil
}

func parseProxyURL(proxyURL string) (*models.InstanceProxy, error) {
	if !strings.Contains(proxyURL, "://") {
		return nil, errors.New("invalid proxy url, missing scheme")
	}

	u, err := url.Parse(proxyURL)
	if err != nil {
		return nil, fmt.Errorf("failed to parse proxy url: %s", whatsmiau.ProxyURLErrorReason(err))
	}

	var username, password string
	if u.User != nil {
		username = u.User.Username()
		password, _ = u.User.Password()
	}

	host, port, err := splitHostPort(u.Host)
	if err != nil {
		return nil, fmt.Errorf("invalid host/port: %w", err)
	}

	return &models.InstanceProxy{
		ProxyHost:     host,
		ProxyPort:     port,
		ProxyProtocol: strings.ToUpper(u.Scheme),
		ProxyUsername: username,
		ProxyPassword: password,
	}, nil
}

func splitHostPort(h string) (string, string, error) {
	parts := strings.Split(h, ":")
	if len(parts) != 2 {
		return "", "", errors.New("expected host:port")
	}
	return parts[0], parts[1], nil
}

func buildQuote(q *dto.MessageRequestQuoted) (*whatsmiau.Quote, error) {
	if q == nil || len(q.Key.Id) == 0 {
		return nil, nil
	}

	quote := &whatsmiau.Quote{
		MessageID: q.Key.Id,
		Message:   q.Message.Conversation,
	}
	if q.Key.Participant != "" {
		p, err := numberToJid(q.Key.Participant)
		if err != nil {
			return nil, fmt.Errorf("invalid quoted participant format")
		}
		quote.Participant = p
	}
	return quote, nil
}

// sendFailStatus maps a send error to its HTTP status: a message type that
// channels do not accept, or a channel-only type sent elsewhere, is a client
// error; anything else stays a 500.
func sendFailStatus(err error) int {
	if errors.Is(err, whatsmiau.ErrNewsletterUnsupported) || errors.Is(err, whatsmiau.ErrNewsletterOnly) {
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}
