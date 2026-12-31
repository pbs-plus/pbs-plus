package sqldb

import (
	"errors"
	"testing"
)

func TestRetryUniqueIDReturnsBaseWhenAvailable(t *testing.T) {
	got, err := RetryUniqueID("job", 5, func(string) (bool, error) {
		return false, nil
	})
	if err != nil {
		t.Fatalf("RetryUniqueID returned unexpected error: %v", err)
	}
	if got != "job" {
		t.Fatalf("RetryUniqueID = %q, want %q", got, "job")
	}
}

func TestRetryUniqueIDIncrementsUntilAvailable(t *testing.T) {
	taken := map[string]bool{"job": true, "job-1": true}
	got, err := RetryUniqueID("job", 5, func(id string) (bool, error) {
		return taken[id], nil
	})
	if err != nil {
		t.Fatalf("RetryUniqueID returned unexpected error: %v", err)
	}
	if got != "job-2" {
		t.Fatalf("RetryUniqueID = %q, want %q", got, "job-2")
	}
}

func TestRetryUniqueIDFailsWhenExhausted(t *testing.T) {
	_, err := RetryUniqueID("job", 3, func(string) (bool, error) {
		return true, nil
	})
	if err == nil {
		t.Fatal("RetryUniqueID succeeded when all attempts were taken, want error")
	}
}

func TestRetryUniqueIDPropagatesExistsError(t *testing.T) {
	wantErr := errors.New("db unavailable")
	_, err := RetryUniqueID("job", 3, func(string) (bool, error) {
		return false, wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("RetryUniqueID error = %v, want %v", err, wantErr)
	}
}
