package alerts

import (
	"strings"
	"testing"
)

func TestDelivery(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		reply                   harkReply
		page, accepted, resolve bool
	}{
		{"new", harkReply{true, "id", 1, false}, true, true, false},
		{"zero delivery", harkReply{true, "id", 0, false}, true, false, true},
		{"restart", harkReply{true, "id", 0, true}, true, true, false},
		{"no identity", harkReply{true, "", 1, false}, true, false, false},
		{"rejected", harkReply{false, "id", 1, false}, true, false, false},
		{"resolved", harkReply{OK: true}, false, true, false},
		{"resolve rejected", harkReply{}, false, false, false},
	} {
		if accepted, resolve := tc.reply.delivery(tc.page); accepted != tc.accepted || resolve != tc.resolve {
			t.Errorf("%s: accepted=%v resolve=%v", tc.name, accepted, resolve)
		}
	}
}

func TestTruncate(t *testing.T) {
	for _, limit := range []int{80, 2000} {
		for _, n := range []int{limit - 1, limit, limit + 1} {
			if got := truncate(strings.Repeat("📡", n), limit); got != strings.Repeat("📡", min(n, limit)) {
				t.Errorf("limit %d, length %d: got %d runes", limit, n, len([]rune(got)))
			}
		}
	}
}
