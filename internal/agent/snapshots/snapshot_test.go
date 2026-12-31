package snapshots

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestReregisterVSSWritersRestartsStoppedServicesOnCancelAtVSS(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var stopped []string
	var started []string
	err := reregisterVSSWritersWith(ctx, func(cmdCtx context.Context, action, svc string) error {
		if action == "stop" {
			if svc == "VSS" {
				cancel()
			}
			if cmdCtx.Err() != nil {
				return cmdCtx.Err()
			}
			stopped = append(stopped, svc)
			return nil
		}
		if action == "start" {
			if cmdCtx.Err() != nil {
				return cmdCtx.Err()
			}
			started = append(started, svc)
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("reregisterVSSWritersWith error = %v, want %v", err, context.Canceled)
	}
	wantStopped := []string{"Winmgmt", "VSS"}
	if !slices.Equal(stopped, wantStopped) {
		t.Fatalf("stopped services = %v, want %v", stopped, wantStopped)
	}
	wantStarted := []string{"VSS", "Winmgmt"}
	if !slices.Equal(started, wantStarted) {
		t.Fatalf("started services = %v, want %v", started, wantStarted)
	}
}

func TestReregisterVSSWritersRestartsAllServicesAfterLastStopCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var started []string
	err := reregisterVSSWritersWith(ctx, func(cmdCtx context.Context, action, svc string) error {
		if action == "stop" && svc == "swprv" {
			cancel()
			return nil
		}
		if action == "start" {
			if cmdCtx.Err() != nil {
				return cmdCtx.Err()
			}
			started = append(started, svc)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("reregisterVSSWritersWith failed after stop-phase cancel: %v", err)
	}
	want := []string{"swprv", "VSS", "Winmgmt"}
	if !slices.Equal(started, want) {
		t.Fatalf("started services = %v, want %v", started, want)
	}
}
