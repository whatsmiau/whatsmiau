package controllers

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

const maxGroupsAllow = 1000

var groupJIDPattern = regexp.MustCompile(`^[0-9]+(-[0-9]+)?@g\.us$`)

// normalizeGroupsAllow validates the group JIDs and removes duplicates. It keeps the
// difference between nil (not sent) and empty (clears the list).
func normalizeGroupsAllow(groups []string) ([]string, error) {
	if groups == nil {
		return nil, nil
	}
	normalized := make([]string, 0, len(groups))
	for _, group := range groups {
		group = strings.TrimSpace(group)
		if !groupJIDPattern.MatchString(group) {
			return nil, fmt.Errorf("groupsAllow has an invalid group JID %q, expected a value ending in @g.us", group)
		}
		if !slices.Contains(normalized, group) {
			normalized = append(normalized, group)
		}
		if len(normalized) > maxGroupsAllow {
			return nil, fmt.Errorf("groupsAllow accepts at most %d groups", maxGroupsAllow)
		}
	}
	return normalized, nil
}
