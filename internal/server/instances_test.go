package server

import (
	"net/http/httptest"
	"testing"
)

func TestPreviewAuthorized(t *testing.T) {
	s := Server{tokens: map[string]string{OperatorTokenKey: "operator-token", "host": "host-token"}}
	for _, tc := range []struct {
		key, authorization string
		want               bool
	}{
		{"operator-token", "", true},
		{"", "Bearer operator-token", true},
		{"wrong", "Bearer operator-token", true},
		{"operator-token", "Bearer wrong", true},
		{"host-token", "Bearer host-token", false},
		{"", "operator-token", false},
		{"", "", false},
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.Header.Set("X-Agent37-Key", tc.key)
		r.Header.Set("Authorization", tc.authorization)
		if got := s.previewAuthorized(r); got != tc.want {
			t.Errorf("key=%q authorization=%q: got %t, want %t", tc.key, tc.authorization, got, tc.want)
		}
	}
}
