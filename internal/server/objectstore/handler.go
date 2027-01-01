//go:build linux

package objectstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

const s3XMLNamespace = "http://s3.amazonaws.com/doc/2006-03-01/"

type Handler struct {
	config           atomic.Pointer[Config]
	createdAt        time.Time
	now              func() time.Time
	index            *keyIndex
	multipartDir     string
	resolveDatastore func(context.Context, string) (string, error)
}

func NewHandler(config Config, createdAt time.Time) (*Handler, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	h := &Handler{createdAt: createdAt.UTC(), now: time.Now}
	h.config.Store(&config)
	return h, nil
}

// Reload swaps the served buckets and credentials in place; already-authenticated requests keep their grant.
func (h *Handler) Reload(config Config) error {
	if err := config.Validate(); err != nil {
		return err
	}
	h.config.Store(&config)
	return nil
}

// Config returns a copy of the configuration h currently serves.
func (h *Handler) Config() Config {
	return *h.config.Load()
}

// SetDatastoreResolver replaces the PBS datastore lookup; it exists for hosts without a PBS CLI such as tests.
func (h *Handler) SetDatastoreResolver(resolve func(context.Context, string) (string, error)) {
	h.resolveDatastore = resolve
}

func (h *Handler) datastoreRoot(ctx context.Context, name string) (string, error) {
	if h.resolveDatastore != nil {
		return h.resolveDatastore(ctx, name)
	}
	return resolveDatastoreRoot(ctx, name)
}

// OpenKeyIndex opens the persistent S3 key index at path; without one every lookup scans snapshots.
func (h *Handler) OpenKeyIndex(ctx context.Context, path string) error {
	index, err := openKeyIndex(ctx, path)
	if err != nil {
		return err
	}
	h.index = index
	return nil
}

func (h *Handler) Close() error {
	if h.index == nil {
		return nil
	}
	err := h.index.Close()
	h.index = nil
	return err
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	config := h.config.Load()
	if r.Header.Get("Authorization") == "" && r.URL.Query().Has("X-Amz-Algorithm") {
		h.servePresigned(w, r, *config)
		return
	}
	credential, err := config.authenticate(r, h.now().UTC())
	if err != nil {
		writeError(w, r, http.StatusForbidden, "AccessDenied", "Access Denied.")
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/")
	if path == "" {
		if r.Method != http.MethodGet {
			writeError(w, r, http.StatusNotImplemented, "NotImplemented", "A header you provided implies functionality that is not implemented.")
			return
		}
		h.listBuckets(w, credential)
		return
	}
	bucketName, objectKey, _ := strings.Cut(path, "/")
	bucket, ok := config.bucket(bucketName)
	if !ok {
		writeError(w, r, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist.")
		return
	}
	if !credential.canAccess(bucketName) {
		writeError(w, r, http.StatusForbidden, "AccessDenied", "Access Denied.")
		return
	}
	if objectKey != "" {
		h.serveObjectRequest(w, r, bucket, credential, objectKey)
		return
	}
	switch {
	case r.Method == http.MethodHead:
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet && hasQueryFlag(r, "location"):
		h.getBucketLocation(w)
	case r.Method == http.MethodGet && hasQueryFlag(r, "uploads"):
		h.listMultipartUploads(w, r, bucket, credential)
	case r.Method == http.MethodGet:
		h.listObjects(w, r, bucket, credential)
	case r.Method == http.MethodPost && hasQueryFlag(r, "delete"):
		h.deleteObjects(w, r, bucket, credential)
	default:
		writeError(w, r, http.StatusNotImplemented, "NotImplemented", "The requested operation is not implemented yet.")
	}
}

func (h *Handler) serveObjectRequest(w http.ResponseWriter, r *http.Request, bucket Bucket, credential Credential, key string) {
	for _, name := range []string{
		"x-amz-server-side-encryption",
		"x-amz-server-side-encryption-customer-algorithm",
		"x-amz-server-side-encryption-customer-key",
		"x-amz-server-side-encryption-customer-key-md5",
		"x-amz-server-side-encryption-aws-kms-key-id",
	} {
		if r.Header.Get(name) != "" {
			writeError(w, r, http.StatusNotImplemented, "NotImplemented", "Server-side encryption is not implemented.")
			return
		}
	}
	query := r.URL.Query()
	if query.Get("uploadId") != "" || hasQueryFlag(r, "uploads") {
		h.serveMultipartRequest(w, r, bucket, credential, key)
		return
	}
	if hasQueryFlag(r, "partNumber") {
		writeError(w, r, http.StatusNotImplemented, "NotImplemented", "The requested operation is not implemented yet.")
		return
	}
	switch r.Method {
	case http.MethodPut:
		if !credential.canWrite(bucket.Name) {
			writeError(w, r, http.StatusForbidden, "AccessDenied", "Access Denied.")
			return
		}
		etag, err := h.putObject(r, bucket, credential, key)
		if err != nil {
			writeObjectError(w, r, err)
			return
		}
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)
	case http.MethodGet, http.MethodHead:
		if !credential.canRead(bucket.Name) {
			writeError(w, r, http.StatusForbidden, "AccessDenied", "Access Denied.")
			return
		}
		if err := h.serveObject(w, r, bucket, key, r.Method == http.MethodHead); err != nil {
			writeObjectError(w, r, err)
		}
	case http.MethodDelete:
		if !credential.canDelete(bucket.Name) {
			writeError(w, r, http.StatusForbidden, "AccessDenied", "Access Denied.")
			return
		}
		if err := h.deleteObject(r.Context(), bucket, credential, key); err != nil {
			writeObjectError(w, r, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		writeError(w, r, http.StatusNotImplemented, "NotImplemented", "The requested operation is not implemented yet.")
	}
}

func writeObjectError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, errObjectNotFound):
		writeError(w, r, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
	case errors.Is(err, errNoSuchUpload):
		writeError(w, r, http.StatusNotFound, "NoSuchUpload", "The specified upload does not exist.")
	case errors.Is(err, errObjectProtected):
		writeError(w, r, http.StatusForbidden, "AccessDenied", "The object is protected and cannot be deleted.")
	case errors.Is(err, errInvalidObjectRange):
		writeError(w, r, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable.")
	case errors.Is(err, errInvalidPayload):
		writeError(w, r, http.StatusBadRequest, "InvalidRequest", err.Error())
	default:
		writeError(w, r, http.StatusInternalServerError, "InternalError", err.Error())
	}
}

type listAllMyBucketsResult struct {
	XMLName xml.Name    `xml:"ListAllMyBucketsResult"`
	XMLNS   string      `xml:"xmlns,attr"`
	Owner   bucketOwner `xml:"Owner"`
	Buckets bucketList  `xml:"Buckets"`
}

type bucketOwner struct {
	ID          string `xml:"ID"`
	DisplayName string `xml:"DisplayName"`
}

type bucketList struct {
	Buckets []bucketEntry `xml:"Bucket"`
}

type bucketEntry struct {
	Name         string `xml:"Name"`
	CreationDate string `xml:"CreationDate"`
}

func (h *Handler) listBuckets(w http.ResponseWriter, credential Credential) {
	names := h.config.Load().bucketNames(credential)
	result := listAllMyBucketsResult{
		XMLNS:   s3XMLNamespace,
		Owner:   bucketOwner{ID: credential.AccessKey, DisplayName: credential.AuthID},
		Buckets: bucketList{Buckets: make([]bucketEntry, 0, len(names))},
	}
	for _, name := range names {
		result.Buckets.Buckets = append(result.Buckets.Buckets, bucketEntry{
			Name: name, CreationDate: h.createdAt.Format(time.RFC3339),
		})
	}
	writeXML(w, http.StatusOK, result)
}

type locationConstraint struct {
	XMLName xml.Name `xml:"LocationConstraint"`
	XMLNS   string   `xml:"xmlns,attr"`
	Region  string   `xml:",chardata"`
}

func (h *Handler) getBucketLocation(w http.ResponseWriter) {
	writeXML(w, http.StatusOK, locationConstraint{XMLNS: s3XMLNamespace, Region: h.config.Load().RegionName()})
}

type errorResponse struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	Resource  string   `xml:"Resource,omitempty"`
	RequestID string   `xml:"RequestId"`
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	writeXML(w, status, errorResponse{Code: code, Message: message, Resource: r.URL.Path, RequestID: requestID()})
}

func writeXML(w http.ResponseWriter, status int, value any) {
	data, err := xml.Marshal(value)
	if err != nil {
		http.Error(w, "encoding response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "%s%s", xml.Header, data)
}

func hasQueryFlag(r *http.Request, name string) bool {
	_, ok := r.URL.Query()[name]
	return ok
}

func requestID() string {
	var id [12]byte
	if _, err := rand.Read(id[:]); err != nil {
		return ""
	}
	return hex.EncodeToString(id[:])
}
