//go:build linux

package proxmox

import (
	"regexp"
	"testing"
)

func TestNormalizeHostname(t *testing.T) {
	validArchive := regexp.MustCompile(`^[A-Za-z0-9_-]*$`)
	cases := []struct {
		name string
		in   string
		want string
	}{
		{name: "dotted host", in: "web.example", want: "web-example"},
		{name: "windows target", in: "my.host - C", want: "my-host---C"},
		{name: "linux target with underscore", in: "my_host - Root", want: "my_host---Root"},
		{name: "kubernetes pvc target", in: "kind-e2e - test-app/rwo-data", want: "kind-e2e---test-app-rwo-data"},
		{name: "special characters", in: "cluster:1/ns@a b.c", want: "cluster-1-ns-a-b-c"},
		{name: "empty", in: "", want: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := NormalizeHostname(tc.in)
			if got != tc.want {
				t.Fatalf("NormalizeHostname(%q) = %q, want %q", tc.in, got, tc.want)
			}
			if !validArchive.MatchString(got) {
				t.Fatalf("NormalizeHostname(%q) = %q contains disallowed characters", tc.in, got)
			}
		})
	}
}
