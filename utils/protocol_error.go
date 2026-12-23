package utils

import (
	"errors"
	"strings"

	"github.com/polymorfa/hypermeow"
)

// protocolErrorMessage preserves the errorMessage text emitted by the previous
// protocol client. HTTP status selection still uses the original error chain.
func protocolErrorMessage(err error) string {
	message := err.Error()
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		legacy, ok := legacyProtocolErrorText(cause)
		if ok {
			if prefix, found := strings.CutSuffix(message, cause.Error()); found {
				return prefix + legacy
			}
		}
	}
	return message
}

func legacyProtocolErrorText(err error) (string, bool) {
	detail := errors.Unwrap(err)
	if detail == nil {
		return "", false
	}
	wrapper, ok := strings.CutSuffix(err.Error(), detail.Error())
	if !ok {
		return "", false
	}
	switch wrapper {
	case "failed to prefetch sessions: ":
		return "failed to check which sessions exist: " + detail.Error(), true
	case "failed to read upload response: ":
		return "failed to parse upload response: " + detail.Error(), true
	case "failed to marshal message for retry cache: ":
		return "failed to marshal message: " + detail.Error(), true
	}

	jidContext, ok := strings.CutPrefix(wrapper, "failed to resolve LID for PN ")
	if !ok {
		return "", false
	}
	jid, ok := strings.CutSuffix(jidContext, ": ")
	if !ok {
		return "", false
	}
	switch {
	case detail.Error() == whatsmeow.ErrRecipientNotOnWhatsApp.Error()+": USync returned no LID for "+jid:
		return whatsmeow.ErrRecipientNotOnWhatsApp.Error() + ": no LID found for " + jid + " from server", true
	case errors.Unwrap(detail) == nil:
		return "", false
	case detail.Error() == "get cached LID for "+jid+": "+errors.Unwrap(detail).Error():
		return "failed to get LID for PN " + jid + ": " + errors.Unwrap(detail).Error(), true
	case detail.Error() == "resolve LID for "+jid+" with USync: "+errors.Unwrap(detail).Error():
		return "failed to get user info for " + jid + " to fill LID cache: " + errors.Unwrap(detail).Error(), true
	default:
		return "", false
	}
}
