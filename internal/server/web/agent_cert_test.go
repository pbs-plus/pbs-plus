//go:build linux

package web

import (
	"crypto/x509"
	"testing"
)

func TestCertMatchesAny(t *testing.T) {
	current := &x509.Certificate{Raw: []byte("current")}
	prev := &x509.Certificate{Raw: []byte("prev")}
	other := &x509.Certificate{Raw: []byte("other")}

	cases := []struct {
		name    string
		cert    *x509.Certificate
		trusted []*x509.Certificate
		want    bool
	}{
		{"current", current, []*x509.Certificate{current, prev}, true},
		{"prev", prev, []*x509.Certificate{current, prev}, true},
		{"none", other, []*x509.Certificate{current, prev}, false},
		{"empty", current, nil, false},
		{"nil cert", nil, []*x509.Certificate{current}, false},
		{"nil entry", current, []*x509.Certificate{nil, current}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := certMatchesAny(tc.cert, tc.trusted); got != tc.want {
				t.Fatalf("certMatchesAny() = %v, want %v", got, tc.want)
			}
		})
	}
}
