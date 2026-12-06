//go:build linux

package coredb

import "testing"

func TestGetAgentTargetName(t *testing.T) {
	tests := []struct {
		hostname string
		volumeID string
		os       string
		want     string
	}{
		{"web-01", "Root", "linux", "web-01 - Root"},
		{"win-01", "C", "windows", "win-01 - C"},
		{"prod-k8s", "default/postgres-data", "kubernetes", "prod-k8s - default/postgres-data"},
	}

	for _, tc := range tests {
		got := GetAgentTargetName(tc.hostname, tc.volumeID, tc.os)
		if got != tc.want {
			t.Errorf("GetAgentTargetName(%q, %q, %q) = %q, want %q", tc.hostname, tc.volumeID, tc.os, got, tc.want)
		}
	}
}
