//go:build linux

package application

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestControlSetupBarrier(t *testing.T) {
	var nilRuntime *Runtime
	nilRuntime.BeginControlSetup()()
	if err := nilRuntime.WaitControlSetup(context.Background()); err != nil {
		t.Fatalf("nil Runtime WaitControlSetup: %v", err)
	}

	rt := &Runtime{}
	if err := rt.WaitControlSetup(context.Background()); err != nil {
		t.Fatalf("idle WaitControlSetup: %v", err)
	}

	end1 := rt.BeginControlSetup()
	end2 := rt.BeginControlSetup()

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- rt.WaitControlSetup(context.Background())
	}()

	select {
	case err := <-waitDone:
		t.Fatalf("WaitControlSetup returned early with %v while setups active", err)
	case <-time.After(30 * time.Millisecond):
	}

	end1()
	end1() // idempotent extra call must not decrement count twice

	select {
	case err := <-waitDone:
		t.Fatalf("WaitControlSetup returned early with %v while setup 2 still active", err)
	case <-time.After(30 * time.Millisecond):
	}

	end2()

	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("WaitControlSetup failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitControlSetup timed out after all setups released")
	}

	end3 := rt.BeginControlSetup()
	defer end3()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := rt.WaitControlSetup(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitControlSetup timeout = %v, want context.DeadlineExceeded", err)
	}
}
