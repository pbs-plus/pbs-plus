//go:build agent && unix

package main

import "testing"

func TestUnixUpdaterInitRespectsAutoUpdateAndContainerEnv(t *testing.T) {
	cases := []struct {
		name              string
		disableAutoUpdate string
		insideContainer   string
		wantInit          bool
	}{
		{
			name:              "enabled_outside_container",
			disableAutoUpdate: "",
			insideContainer:   "",
			wantInit:          true,
		},
		{
			name:              "disabled_outside_container",
			disableAutoUpdate: envTrue,
			insideContainer:   "",
			wantInit:          false,
		},
		{
			name:              "enabled_inside_container",
			disableAutoUpdate: "",
			insideContainer:   envTrue,
			wantInit:          false,
		},
		{
			name:              "disabled_inside_container",
			disableAutoUpdate: envTrue,
			insideContainer:   envTrue,
			wantInit:          false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(disableAutoUpdateEnvVar, tc.disableAutoUpdate)
			t.Setenv(containerEnvVar, tc.insideContainer)
			if got := shouldInitUpdater(); got != tc.wantInit {
				t.Fatalf("shouldInitUpdater() = %v, want %v", got, tc.wantInit)
			}
		})
	}
}
