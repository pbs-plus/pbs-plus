//go:build linux

package objectstore

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func presignedHandler(t *testing.T) (*Handler, string) {
	t.Helper()
	handler, _, _ := newRoundTripHandler(t)
	config := handler.Config()
	config.PresignSecret = strings.Repeat("p", minimumPresignSecretLength)
	if err := handler.Reload(config); err != nil {
		t.Fatal(err)
	}
	return handler, config.PresignSecret
}

func TestPresignedURLRoundTrip(t *testing.T) {
	handler, secret := presignedHandler(t)
	mustPutKey(t, handler, "dumps/orders.sql.gz", []byte("orders-dump"))

	signed, err := PresignURL(handler.Config(), http.MethodGet, "http://s3.test/mariadb/dumps/orders.sql.gz", DefaultPresignExpiry, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	response := serve(t, handler, httptest.NewRequestWithContext(t.Context(), http.MethodGet, signed, nil))
	mustStatus(t, response, http.StatusOK)
	body, _ := io.ReadAll(response.Body)
	if string(body) != "orders-dump" {
		t.Fatalf("body = %q", body)
	}

	head, err := PresignURL(handler.Config(), http.MethodHead, "http://s3.test/mariadb/dumps/orders.sql.gz", DefaultPresignExpiry, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	mustStatus(t, serve(t, handler, httptest.NewRequestWithContext(t.Context(), http.MethodHead, head, nil)), http.StatusOK)

	if strings.Contains(signed, secret) {
		t.Fatal("presigned URL leaks the presign secret")
	}
	if handler.StatObject(t.Context(), "mariadb", "dumps/orders.sql.gz") != nil {
		t.Fatal("StatObject() reported the stored object missing")
	}
	if handler.StatObject(t.Context(), "mariadb", "missing.sql.gz") == nil {
		t.Fatal("StatObject() reported a missing object present")
	}
}

func TestPresignedURLRejectsMisuse(t *testing.T) {
	handler, _ := presignedHandler(t)
	mustPutKey(t, handler, "dumps/orders.sql.gz", []byte("orders-dump"))
	mustPutKey(t, handler, "dumps/other.sql.gz", []byte("other-dump"))
	now := time.Now().Truncate(time.Second)
	signed, err := PresignURL(handler.Config(), http.MethodGet, "http://s3.test/mariadb/dumps/orders.sql.gz", time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		method string
		target string
		now    func() time.Time
		want   int
	}{
		{name: "put through presigned url", method: http.MethodPut, target: signed, want: http.StatusMethodNotAllowed},
		{name: "delete through presigned url", method: http.MethodDelete, target: signed, want: http.StatusMethodNotAllowed},
		{name: "list multipart uploads", method: http.MethodGet, target: signed + "&uploads=", want: http.StatusBadRequest},
		{name: "unsigned extra parameter", method: http.MethodGet, target: signed + "&prefix=x", want: http.StatusBadRequest},
		{name: "tampered signature", method: http.MethodGet, target: signed[:len(signed)-1] + "0", want: http.StatusForbidden},
		{name: "expired", method: http.MethodGet, target: signed, now: func() time.Time { return now.Add(2 * time.Minute) }, want: http.StatusForbidden},
		{name: "expired exactly", method: http.MethodGet, target: signed, now: func() time.Time { return now.Add(time.Minute) }, want: http.StatusOK},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			previous := handler.now
			if test.now != nil {
				handler.now = test.now
			}
			t.Cleanup(func() { handler.now = previous })
			mustStatus(t, serve(t, handler, httptest.NewRequestWithContext(t.Context(), test.method, test.target, nil)), test.want)
		})
	}

	other, err := PresignURL(handler.Config(), http.MethodGet, "http://s3.test/mariadb/dumps/other.sql.gz", time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	swapped := strings.Replace(other, "dumps/other.sql.gz", "dumps/orders.sql.gz", 1)
	mustStatus(t, serve(t, handler, httptest.NewRequestWithContext(t.Context(), http.MethodGet, swapped, nil)), http.StatusForbidden)

	rotated := handler.Config()
	rotated.PresignSecret = strings.Repeat("q", minimumPresignSecretLength)
	if err := handler.Reload(rotated); err != nil {
		t.Fatal(err)
	}
	mustStatus(t, serve(t, handler, httptest.NewRequestWithContext(t.Context(), http.MethodGet, signed, nil)), http.StatusForbidden)
}

func TestPresignURLRejectsInvalidRequests(t *testing.T) {
	config := testConfig()
	if _, err := PresignURL(config, http.MethodGet, "http://s3.test/mariadb/k", time.Minute, time.Now()); err == nil {
		t.Fatal("presign without secret succeeded")
	}
	config.PresignSecret = strings.Repeat("p", minimumPresignSecretLength)
	now := time.Now()
	for _, test := range []struct {
		name    string
		method  string
		target  string
		expires time.Duration
	}{
		{name: "put", method: http.MethodPut, target: "http://s3.test/mariadb/k", expires: time.Minute},
		{name: "bucket root", method: http.MethodGet, target: "http://s3.test/mariadb", expires: time.Minute},
		{name: "service root", method: http.MethodGet, target: "http://s3.test", expires: time.Minute},
		{name: "too long", method: http.MethodGet, target: "http://s3.test/mariadb/k", expires: MaximumPresignExpiry + time.Second},
		{name: "zero", method: http.MethodGet, target: "http://s3.test/mariadb/k", expires: 0},
		{name: "pre-signed endpoint", method: http.MethodGet, target: "http://s3.test/mariadb/k?X-Amz-Date=20260101T000000Z", expires: time.Minute},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := PresignURL(config, test.method, test.target, test.expires, now); err == nil {
				t.Fatalf("PresignURL(%s) succeeded", test.name)
			}
		})
	}
	if _, err := PresignURL(config, http.MethodGet, "http://s3.test/mariadb/k", MaximumPresignExpiry, now); err != nil {
		t.Fatalf("PresignURL() at maximum expiry = %v", err)
	}
}
