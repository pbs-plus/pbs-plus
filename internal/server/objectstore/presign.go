//go:build linux

package objectstore

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/minio/minio-go/v7/pkg/s3utils"
)

const (
	DefaultPresignExpiry = 15 * time.Minute
	MaximumPresignExpiry = time.Hour

	unsignedPayload = "UNSIGNED-PAYLOAD"
)

// StatObject resolves key in bucketName against the served config, returning errObjectNotFound when absent.
func (h *Handler) StatObject(ctx context.Context, bucketName, key string) error {
	bucket, ok := h.config.Load().bucket(bucketName)
	if !ok {
		return errObjectNotFound
	}
	_, _, err := h.locateObject(ctx, bucket, key)
	return err
}

// PresignURL returns a URL granting method on scheme://host/bucket/key until now+expires, bound to that one object.
func PresignURL(config Config, method, endpoint string, expires time.Duration, now time.Time) (string, error) {
	if config.PresignSecret == "" {
		return "", errors.New("presign secret is not configured")
	}
	if method != http.MethodGet && method != http.MethodHead {
		return "", errors.New("presigned urls support only GET and HEAD")
	}
	if expires < time.Second || expires > MaximumPresignExpiry {
		return "", fmt.Errorf("expires must be between 1s and %s", MaximumPresignExpiry)
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("presign endpoint: %w", err)
	}
	bucketName, key, _ := strings.Cut(strings.TrimPrefix(parsed.Path, "/"), "/")
	if bucketName == "" || key == "" {
		return "", errors.New("presign endpoint must address one object")
	}
	stamp := now.UTC().Truncate(time.Second)
	date := stamp.Format("20060102")
	region := config.RegionName()
	query := parsed.Query()
	for name := range query {
		if strings.HasPrefix(name, "X-Amz-") {
			return "", fmt.Errorf("presign endpoint already carries %s", name)
		}
	}
	query.Set("X-Amz-Algorithm", signatureAlgorithm)
	query.Set("X-Amz-Credential", PresignAccessKey+"/"+date+"/"+region+"/s3/aws4_request")
	query.Set("X-Amz-Date", stamp.Format(signatureTimeFormat))
	query.Set("X-Amz-Expires", strconv.FormatInt(int64(expires/time.Second), 10))
	query.Set("X-Amz-SignedHeaders", "host")
	canonicalRequest := strings.Join([]string{
		method,
		s3utils.EncodePath(parsed.Path),
		canonicalQuery(query),
		"host:" + parsed.Host + "\n",
		"host",
		unsignedPayload,
	}, "\n")
	sig := presignSignature(config.PresignSecret, date, region, stamp, canonicalRequest)
	query.Set("X-Amz-Signature", hex.EncodeToString(sig))
	parsed.RawQuery = query.Encode()
	return parsed.String(), nil
}

// VerifyPresigned checks a query-string-signed GET or HEAD against secret; the URL must sign only host.
func VerifyPresigned(r *http.Request, secret, region string, now time.Time) error {
	if secret == "" {
		return errors.New("presign secret is not configured")
	}
	query := r.URL.Query()
	if query.Get("X-Amz-Algorithm") != signatureAlgorithm {
		return errors.New("unsupported signing algorithm")
	}
	parts := strings.Split(query.Get("X-Amz-Credential"), "/")
	if len(parts) != 5 || parts[0] != PresignAccessKey || parts[2] != region || parts[3] != "s3" || parts[4] != "aws4_request" {
		return errors.New("credential scope does not match the request")
	}
	signedAt, err := time.Parse(signatureTimeFormat, query.Get("X-Amz-Date"))
	if err != nil || signedAt.Format("20060102") != parts[1] {
		return errors.New("invalid x-amz-date")
	}
	expires, err := strconv.Atoi(query.Get("X-Amz-Expires"))
	if err != nil || expires < 1 || time.Duration(expires)*time.Second > MaximumPresignExpiry {
		return errors.New("invalid x-amz-expires")
	}
	if signedAt.After(now) || now.After(signedAt.Add(time.Duration(expires)*time.Second)) {
		return errors.New("presigned url is no longer valid")
	}
	if query.Get("X-Amz-SignedHeaders") != "host" {
		return errors.New("presigned urls must sign only the host header")
	}
	provided, err := hex.DecodeString(query.Get("X-Amz-Signature"))
	if err != nil || len(provided) != sha256.Size {
		return errors.New("invalid signature")
	}
	query.Del("X-Amz-Signature")
	payloadHash := query.Get("X-Amz-Content-Sha256")
	if payloadHash == "" {
		payloadHash = unsignedPayload
	}
	canonicalRequest := strings.Join([]string{
		r.Method,
		s3utils.EncodePath(r.URL.Path),
		canonicalQuery(query),
		"host:" + r.Host + "\n",
		"host",
		payloadHash,
	}, "\n")
	expected := presignSignature(secret, parts[1], region, signedAt, canonicalRequest)
	if subtle.ConstantTimeCompare(provided, expected) != 1 {
		return errors.New("signature does not match")
	}
	return nil
}

func presignSignature(secret, date, region string, stamp time.Time, canonicalRequest string) []byte {
	requestHash := sha256.Sum256([]byte(canonicalRequest))
	stringToSign := strings.Join([]string{
		signatureAlgorithm,
		stamp.Format(signatureTimeFormat),
		date + "/" + region + "/s3/aws4_request",
		hex.EncodeToString(requestHash[:]),
	}, "\n")
	return signature(secret, date, region, stringToSign)
}

// canonicalQuery is the SigV4 canonical query string: sorted, RFC 3986 encoded, spaces as %20.
func canonicalQuery(values url.Values) string {
	return strings.ReplaceAll(values.Encode(), "+", "%20")
}

// servePresigned serves a query-string-signed GET or HEAD for exactly the signed object and nothing else.
func (h *Handler) servePresigned(w http.ResponseWriter, r *http.Request, config Config) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeError(w, r, http.StatusMethodNotAllowed, "MethodNotAllowed", "Presigned URLs only allow GET and HEAD.")
		return
	}
	bucketName, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if bucketName == "" || key == "" {
		writeError(w, r, http.StatusForbidden, "AccessDenied", "Access Denied.")
		return
	}
	bucket, ok := config.bucket(bucketName)
	if !ok {
		writeError(w, r, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist.")
		return
	}
	for name := range r.URL.Query() {
		if !strings.HasPrefix(name, "X-Amz-") {
			writeError(w, r, http.StatusBadRequest, "InvalidRequest", "Only X-Amz-* query parameters are allowed on presigned URLs.")
			return
		}
	}
	if err := VerifyPresigned(r, config.PresignSecret, config.RegionName(), h.now().UTC()); err != nil {
		writeError(w, r, http.StatusForbidden, "AccessDenied", "Access Denied.")
		return
	}
	if err := h.serveObject(w, r, bucket, key, r.Method == http.MethodHead); err != nil {
		writeObjectError(w, r, err)
	}
}
