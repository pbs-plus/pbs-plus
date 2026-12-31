//go:build linux

package s3repo

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/signer"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/server/objectstore"
	"github.com/pbs-plus/pbs-plus/internal/server/pbspublish"
)

func useTempState(t *testing.T) {
	t.Helper()
	old := conf.StatePrefix
	conf.StatePrefix = t.TempDir()
	t.Cleanup(func() { conf.StatePrefix = old; StopAll() })
}

// startTestRepository runs configured against a temporary datastore so uploads work off a PBS host.
func startTestRepository(t *testing.T, configured Repository) *instance {
	t.Helper()
	useTempState(t)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, ".chunks"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".lock"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(stateDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	restoreDirs := pbspublish.SetRuntimeDirs(t.TempDir(), t.TempDir())
	previousResolver := datastoreResolver
	datastoreResolver = func(context.Context, string) (string, error) { return root, nil }
	t.Cleanup(restoreDirs)
	t.Cleanup(func() { datastoreResolver = previousResolver })
	if err := Apply(t.Context(), configured); err != nil {
		t.Fatal(err)
	}
	mgr.mu.RLock()
	defer mgr.mu.RUnlock()
	if inst := mgr.instances[configured.Name]; inst != nil {
		return inst
	}
	t.Fatalf("repository %s is not running: %v", configured.Name, mgr.errs[configured.Name])
	return nil
}

func s3Client(t *testing.T, inst *instance, accessKey, secretKey string) *minio.Client {
	t.Helper()
	endpoint, err := url.Parse(inst.endpoint(""))
	if err != nil {
		t.Fatal(err)
	}
	client, err := minio.New(endpoint.Host, &minio.Options{
		Creds: credentials.NewStaticV4(accessKey, secretKey, ""), Secure: false, Region: "us-east-1", BucketLookup: minio.BucketLookupPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func putObject(t *testing.T, client *minio.Client, bucket, key, body string) error {
	t.Helper()
	_, err := client.PutObject(context.Background(), bucket, key, strings.NewReader(body), int64(len(body)), minio.PutObjectOptions{})
	return err
}

func getObject(t *testing.T, client *minio.Client, bucket, key string) (string, error) {
	t.Helper()
	object, err := client.GetObject(context.Background(), bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return "", err
	}
	data, err := io.ReadAll(object)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func listKeys(t *testing.T, client *minio.Client, bucket string) ([]string, error) {
	t.Helper()
	var keys []string
	var listErr error
	for object := range client.ListObjects(context.Background(), bucket, minio.ListObjectsOptions{Recursive: true}) {
		if object.Err != nil {
			listErr = object.Err
		} else {
			keys = append(keys, object.Key)
		}
	}
	return keys, listErr
}

func accessDenied(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("request succeeded, want AccessDenied")
	}
	if code := minio.ToErrorResponse(err).Code; code != "AccessDenied" {
		t.Fatalf("error code = %q, want AccessDenied (%v)", code, err)
	}
}

var uploadIDPattern = regexp.MustCompile(`<UploadId>([^<]+)</UploadId>`)

// rawRequest sends a SigV4-signed request to inst and returns the status and body.
func rawRequest(t *testing.T, inst *instance, method, path, accessKey, secretKey string, body []byte) (int, string) {
	t.Helper()
	endpoint := strings.TrimRight(inst.endpoint(""), "/")
	request, err := http.NewRequestWithContext(t.Context(), method, endpoint+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		sum := sha256.Sum256(body)
		request.Header.Set("X-Amz-Content-Sha256", hex.EncodeToString(sum[:]))
	}
	response, err := http.DefaultClient.Do(signer.SignV4(*request, accessKey, secretKey, "", "us-east-1"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	data, _ := io.ReadAll(response.Body)
	return response.StatusCode, string(data)
}

func startUpload(t *testing.T, inst *instance, bucket, key, accessKey, secretKey string) string {
	t.Helper()
	status, body := rawRequest(t, inst, http.MethodPost, "/"+bucket+"/"+key+"?uploads", accessKey, secretKey, nil)
	match := uploadIDPattern.FindStringSubmatch(body)
	if status != http.StatusOK || len(match) != 2 {
		t.Fatalf("initiate upload = %d %s", status, body)
	}
	return match[1]
}

func readAudit(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir(), "audit.log"))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestScopeMutations(t *testing.T) {
	useTempState(t)
	configured := testRepository()
	if err := Save(configured); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	actor := "console@pam!provision=abc"
	req := ScopeRequest{Database: "orders", Environment: "prod"}
	scope, secret, created, err := CreateScope(ctx, configured.Name, req, actor)
	if err != nil || !created || secret == "" {
		t.Fatalf("CreateScope() = %+v, %q, %v, %v", scope, secret, created, err)
	}
	if scope.Bucket != "db-orders" || !strings.HasPrefix(scope.AccessKey, "db-orders-") || scope.Permissions != (Permissions{Read: true, Write: true}) {
		t.Fatalf("scope = %+v", scope)
	}
	stored, _, _ := Load(configured.Name)
	if !strings.Contains(stored.Config.PresignSecret, "") || len(stored.Config.PresignSecret) < 32 {
		t.Fatal("presign secret missing")
	}
	var credential objectstore.Credential
	for _, c := range stored.Config.Credentials {
		if c.AccessKey == scope.AccessKey {
			credential = c
		}
	}
	if credential.AuthID != "orders@pbs-plus" || len(credential.Grants) != 1 || credential.Grants[0] != (objectstore.Grant{Bucket: "db-orders", Read: true, Write: true}) {
		t.Fatalf("credential = %+v", credential)
	}
	if credential.SecretKey != secret {
		t.Fatal("stored secret differs from issued secret")
	}
	running := Handler(configured.Name).Config()
	if len(running.Buckets) != 2 || len(running.Credentials) != 2 {
		t.Fatalf("running config has %d buckets and %d credentials, want 2 and 2", len(running.Buckets), len(running.Credentials))
	}

	again, againSecret, createdAgain, err := CreateScope(ctx, configured.Name, req, actor)
	if err != nil || createdAgain || againSecret != "" || again.AccessKey != scope.AccessKey {
		t.Fatalf("idempotent CreateScope() = %+v, %q, %v, %v", again, againSecret, createdAgain, err)
	}
	if _, _, _, err := CreateScope(ctx, configured.Name, ScopeRequest{Database: "orders", Environment: "staging"}, actor); !errors.Is(err, ErrScopeConflict) {
		t.Fatalf("conflicting CreateScope() err = %v, want ErrScopeConflict", err)
	}
	for _, bad := range []ScopeRequest{
		{Database: "Bad_Name", Environment: "prod"},
		{Database: "orders", Environment: "Prod"},
		{Database: "billing", Environment: "dev"},
	} {
		if _, _, _, err := CreateScope(ctx, configured.Name, bad, actor); err == nil {
			t.Fatalf("CreateScope(%+v) succeeded", bad)
		}
	}
	if _, _, _, err := CreateScope(ctx, configured.Name, ScopeRequest{Database: "billing", Environment: "dev"}, actor); !errors.Is(err, ErrEnvironmentNotConfigured) {
		t.Fatalf("CreateScope() in an unconfigured environment err = %v", err)
	}
	stored, _, _ = Load(configured.Name)
	for _, b := range stored.Config.Buckets {
		if b.Name == "db-orders" && (b.Datastore != "store" || b.BackupType != "host" || b.BackupID != "orders") {
			t.Fatalf("scope bucket = %+v, want storage pinned to the prod environment", b)
		}
	}
	if _, _, _, err := CreateScope(ctx, "missing", req, actor); !errors.Is(err, ErrRepositoryNotFound) {
		t.Fatalf("CreateScope() on missing repository err = %v", err)
	}

	rotated, newSecret, err := RotateScope(ctx, configured.Name, "orders", time.Hour, actor)
	if err != nil || newSecret == "" || rotated.AccessKey == scope.AccessKey {
		t.Fatalf("RotateScope() = %+v, %q, %v", rotated, newSecret, err)
	}
	if rotated.Previous == nil || rotated.Previous.AccessKey != scope.AccessKey || time.Until(time.Unix(rotated.Previous.RetireAt, 0)) > time.Hour {
		t.Fatalf("rotated.Previous = %+v", rotated.Previous)
	}
	if got, _ := GetScope(configured.Name, "orders"); got.Previous.AccessKey != scope.AccessKey {
		t.Fatal("GetScope() does not report the previous key")
	}
	second, _, err := RotateScope(ctx, configured.Name, "orders", time.Hour, actor)
	if err != nil || second.Previous.AccessKey != rotated.AccessKey {
		t.Fatalf("second RotateScope() = %+v, %v", second, err)
	}
	running = Handler(configured.Name).Config()
	if len(running.Credentials) != 3 {
		t.Fatalf("running config has %d credentials after two rotations, want 3", len(running.Credentials))
	}
	for _, c := range running.Credentials {
		if c.AccessKey == scope.AccessKey {
			t.Fatal("first key survived a second rotation")
		}
	}
	if _, _, err := RotateScope(ctx, configured.Name, "orders", MaximumRotationGrace+time.Second, actor); err == nil {
		t.Fatal("RotateScope() accepted a grace above the maximum")
	}
	if _, _, err := RotateScope(ctx, configured.Name, "billing", time.Hour, actor); !errors.Is(err, ErrScopeNotFound) {
		t.Fatalf("RotateScope() on missing scope err = %v", err)
	}
	retired, err := RetireExpired(ctx, configured.Name, time.Now().Add(2*time.Hour))
	if err != nil || len(retired) != 1 || retired[0] != rotated.AccessKey {
		t.Fatalf("RetireExpired() = %v, %v", retired, err)
	}
	if got, _ := GetScope(configured.Name, "orders"); got.Previous != nil {
		t.Fatal("previous key survived retirement")
	}
	if len(Handler(configured.Name).Config().Credentials) != 2 {
		t.Fatal("retired key is still served")
	}

	if err := RevokeScope(ctx, configured.Name, "orders", actor); err != nil {
		t.Fatal(err)
	}
	if _, err := GetScope(configured.Name, "orders"); !errors.Is(err, ErrScopeNotFound) {
		t.Fatalf("GetScope() after revoke err = %v", err)
	}
	running = Handler(configured.Name).Config()
	if len(running.Buckets) != 1 || len(running.Credentials) != 1 {
		t.Fatalf("running config after revoke has %d buckets and %d credentials", len(running.Buckets), len(running.Credentials))
	}
	if err := RevokeScope(ctx, configured.Name, "orders", actor); !errors.Is(err, ErrScopeNotFound) {
		t.Fatalf("double RevokeScope() err = %v", err)
	}

	auditLog := readAudit(t)
	for _, action := range []string{"scope.create", "scope.create.existing", "scope.rotate", "scope.retire", "scope.revoke"} {
		if !strings.Contains(auditLog, `"action":"`+action+`"`) {
			t.Errorf("audit log lacks %s", action)
		}
	}
	for _, secret := range []string{newSecret, secret} {
		if strings.Contains(auditLog, secret) {
			t.Error("audit log leaks a secret key")
		}
	}
}

func TestValidateScopesRejectsBrokenState(t *testing.T) {
	useTempState(t)
	configured := testRepository()
	if err := Save(configured); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, _, _, err := CreateScope(ctx, configured.Name, ScopeRequest{Database: "orders", Environment: "prod"}, "actor"); err != nil {
		t.Fatal(err)
	}
	base, _, _ := Load(configured.Name)
	tests := []struct {
		name   string
		mutate func(*Repository)
		want   string
	}{
		{name: "bucket dropped", mutate: func(r *Repository) { r.Config.Buckets = r.Config.Buckets[:1] }, want: "db-orders"},
		{name: "key dropped", mutate: func(r *Repository) { r.Config.Credentials = r.Config.Credentials[:1] }, want: "exactly once"},
		{name: "grant widened", mutate: func(r *Repository) {
			r.Config.Credentials[1].Grants = append(r.Config.Credentials[1].Grants, objectstore.Grant{Bucket: "backups", Read: true})
		}, want: "exactly the scope's grant"},
		{name: "owner changed", mutate: func(r *Repository) { r.Config.Credentials[1].AuthID = "other@pbs-plus" }, want: "has owner"},
		{name: "stray key with scope owner", mutate: func(r *Repository) {
			r.Config.Credentials = append(r.Config.Credentials, objectstore.Credential{AccessKey: "stray", SecretKey: "stray-secret-key", AuthID: "orders@pbs-plus", Grants: []objectstore.Grant{{Bucket: "db-orders", Read: true}}})
		}, want: "belongs to no scope"},
		{name: "bucket renamed", mutate: func(r *Repository) { r.Scopes[0].Bucket = "elsewhere" }, want: "bucket must be"},
		{name: "environment invalid", mutate: func(r *Repository) { r.Scopes[0].Environment = "Prod" }, want: "environment"},
		{name: "duplicate provisioner", mutate: func(r *Repository) {
			r.Provisioners = []Provisioner{{AuthID: "a@pam!t"}, {AuthID: "a@pam!t"}}
		}, want: "more than once"},
		{name: "provisioner auth id invalid", mutate: func(r *Repository) {
			r.Provisioners = []Provisioner{{AuthID: "a@pam!t:with:colon"}}
		}, want: "invalid auth id"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			broken := base
			broken.Scopes = append([]Scope(nil), base.Scopes...)
			broken.Provisioners = append([]Provisioner(nil), base.Provisioners...)
			broken.Config.Buckets = append([]objectstore.Bucket(nil), base.Config.Buckets...)
			broken.Config.Credentials = append([]objectstore.Credential(nil), base.Config.Credentials...)
			test.mutate(&broken)
			if err := Validate(broken); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("Validate() = %v, want %q", err, test.want)
			}
		})
	}
	if err := Validate(base); err != nil {
		t.Fatalf("Validate(base) = %v", err)
	}
}

func TestProvisioners(t *testing.T) {
	useTempState(t)
	configured := testRepository()
	if err := Save(configured); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	r, err := UpsertProvisioner(ctx, configured.Name, Provisioner{AuthID: "console@pam!provision=abc", Environments: []string{"prod", "prod", " staging"}}, "admin")
	if err != nil {
		t.Fatal(err)
	}
	if !r.ScopeAllowed("console@pam!provision=abc", "prod") || !r.ScopeAllowed("console@pam!provision=abc", "staging") || r.ScopeAllowed("console@pam!provision=abc", "dev") || r.ScopeAllowed("other@pam!x", "prod") {
		t.Fatalf("ScopeAllowed() disagrees with binding %+v", r.Provisioners)
	}
	if _, err := UpsertProvisioner(ctx, configured.Name, Provisioner{AuthID: "console@pam!provision=abc", Environments: []string{"Prod"}}, "admin"); err == nil {
		t.Fatal("UpsertProvisioner() accepted an invalid environment")
	}
	r, err = UpsertProvisioner(ctx, configured.Name, Provisioner{AuthID: "console@pam!provision=abc"}, "admin")
	if err != nil || len(r.Provisioners) != 1 || !r.ScopeAllowed("console@pam!provision=abc", "anything") {
		t.Fatalf("UpsertProvisioner() = %+v, %v", r.Provisioners, err)
	}
	if err := DeleteProvisioner(ctx, configured.Name, "console@pam!provision=abc", "admin"); err != nil {
		t.Fatal(err)
	}
	if err := DeleteProvisioner(ctx, configured.Name, "console@pam!provision=abc", "admin"); err != nil {
		t.Fatalf("DeleteProvisioner() twice = %v", err)
	}
	stored, _, _ := Load(configured.Name)
	if len(stored.Provisioners) != 0 {
		t.Fatalf("provisioners = %+v after delete", stored.Provisioners)
	}
}

func TestScopeIsolationAcceptance(t *testing.T) {
	inst := startTestRepository(t, testRepository())
	ctx := context.Background()
	orders, ordersSecret, _, err := CreateScope(t.Context(), "s3-test", ScopeRequest{Database: "orders", Environment: "prod"}, "console")
	if err != nil {
		t.Fatal(err)
	}
	billing, billingSecret, _, err := CreateScope(t.Context(), "s3-test", ScopeRequest{Database: "billing", Environment: "prod"}, "console")
	if err != nil {
		t.Fatal(err)
	}
	clientA := s3Client(t, inst, orders.AccessKey, ordersSecret)
	clientB := s3Client(t, inst, billing.AccessKey, billingSecret)

	if err := putObject(t, clientA, orders.Bucket, "dumps/orders-1.sql.gz", "orders dump one"); err != nil {
		t.Fatal(err)
	}
	if err := putObject(t, clientB, billing.Bucket, "dumps/billing-1.sql.gz", "billing dump one"); err != nil {
		t.Fatal(err)
	}

	keys, err := listKeys(t, clientA, orders.Bucket)
	if err != nil || len(keys) != 1 || keys[0] != "dumps/orders-1.sql.gz" {
		t.Fatalf("A lists %v, %v", keys, err)
	}
	buckets, err := clientA.ListBuckets(ctx)
	if err != nil || len(buckets) != 1 || buckets[0].Name != orders.Bucket {
		t.Fatalf("A sees buckets %+v, %v", buckets, err)
	}
	if _, err := listKeys(t, clientA, billing.Bucket); err == nil {
		t.Fatal("A listed B's bucket")
	} else {
		accessDenied(t, err)
	}
	if _, err := getObject(t, clientA, billing.Bucket, "dumps/billing-1.sql.gz"); err == nil {
		t.Fatal("A read B's dump")
	} else {
		accessDenied(t, err)
	}
	if err := putObject(t, clientA, billing.Bucket, "dumps/billing-1.sql.gz", "overwritten"); err == nil {
		t.Fatal("A overwrote B's dump")
	} else {
		accessDenied(t, err)
	}
	if err := clientA.RemoveObject(ctx, billing.Bucket, "dumps/billing-1.sql.gz", minio.RemoveObjectOptions{}); err == nil {
		t.Fatal("A deleted B's dump")
	} else {
		accessDenied(t, err)
	}
	objects := make(chan minio.ObjectInfo, 1)
	objects <- minio.ObjectInfo{Key: "dumps/billing-1.sql.gz"}
	close(objects)
	failures := 0
	for failure := range clientA.RemoveObjects(ctx, billing.Bucket, objects, minio.RemoveObjectsOptions{}) {
		accessDenied(t, failure.Err)
		failures++
	}
	if failures == 0 {
		t.Fatal("batch delete of B's dump reported no failure")
	}
	if status, _ := rawRequest(t, inst, http.MethodPost, "/"+billing.Bucket+"/dumps/billing-2.sql.gz?uploads", orders.AccessKey, ordersSecret, nil); status != http.StatusForbidden {
		t.Fatalf("A initiated a multipart upload in B's bucket: status %d", status)
	}

	uploadA := startUpload(t, inst, orders.Bucket, "dumps/orders-2.sql.gz", orders.AccessKey, ordersSecret)
	uploadB := startUpload(t, inst, billing.Bucket, "dumps/billing-2.sql.gz", billing.AccessKey, billingSecret)
	part := func(bucket, key, uploadID, accessKey, secret string) int {
		status, _ := rawRequest(t, inst, http.MethodPut, "/"+bucket+"/"+key+"?partNumber=1&uploadId="+uploadID, accessKey, secret, []byte("part"))
		return status
	}
	complete := func(bucket, key, uploadID, accessKey, secret string) int {
		body := []byte("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"x\"</ETag></Part></CompleteMultipartUpload>")
		status, _ := rawRequest(t, inst, http.MethodPost, "/"+bucket+"/"+key+"?uploadId="+uploadID, accessKey, secret, body)
		return status
	}
	if status := part(orders.Bucket, "dumps/orders-2.sql.gz", uploadB, orders.AccessKey, ordersSecret); status != http.StatusNotFound {
		t.Fatalf("A wrote a part with B's upload id: status %d", status)
	}
	if status := complete(orders.Bucket, "dumps/orders-2.sql.gz", uploadB, orders.AccessKey, ordersSecret); status != http.StatusNotFound {
		t.Fatalf("A completed an upload with B's upload id: status %d", status)
	}
	if status := part(billing.Bucket, "dumps/billing-2.sql.gz", uploadB, orders.AccessKey, ordersSecret); status != http.StatusForbidden {
		t.Fatalf("A wrote a part in B's bucket: status %d", status)
	}
	if status := part(orders.Bucket, "dumps/orders-2.sql.gz", uploadA, orders.AccessKey, ordersSecret); status != http.StatusOK {
		t.Fatalf("A wrote its own part: status %d", status)
	}
	if body, err := getObject(t, clientB, billing.Bucket, "dumps/billing-1.sql.gz"); err != nil || body != "billing dump one" {
		t.Fatalf("B's dump = %q, %v after A's attempts", body, err)
	}

	rotated, rotatedSecret, err := RotateScope(t.Context(), "s3-test", "orders", time.Hour, "console")
	if err != nil {
		t.Fatal(err)
	}
	clientNew := s3Client(t, inst, rotated.AccessKey, rotatedSecret)
	if inst2 := instanceFor("s3-test"); inst2 != inst {
		t.Fatal("rotation restarted the listener")
	}
	for name, client := range map[string]*minio.Client{"old": clientA, "new": clientNew} {
		if body, err := getObject(t, client, orders.Bucket, "dumps/orders-1.sql.gz"); err != nil || body != "orders dump one" {
			t.Fatalf("%s key reads %q, %v after rotation", name, body, err)
		}
	}
	if _, err := RetireExpired(t.Context(), "s3-test", time.Now().Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := getObject(t, clientA, orders.Bucket, "dumps/orders-1.sql.gz"); err == nil {
		t.Fatal("retired key still reads")
	} else {
		accessDenied(t, err)
	}
	if keys, err := listKeys(t, clientNew, orders.Bucket); err != nil || len(keys) != 1 {
		t.Fatalf("new key lists %v, %v after retirement", keys, err)
	}

	current, currentSecret, err := RotateScope(t.Context(), "s3-test", "orders", time.Hour, "console")
	if err != nil {
		t.Fatal(err)
	}
	currentClient := s3Client(t, inst, current.AccessKey, currentSecret)
	for range 2 {
		if err := ArchiveScope(t.Context(), "s3-test", "orders", "console"); err != nil {
			t.Fatal(err)
		}
	}
	archived, err := GetScope("s3-test", "orders")
	if err != nil || archived.ArchivedAt == 0 || archived.AccessKey != "" || archived.Previous != nil || archived.Bucket != orders.Bucket {
		t.Fatalf("archive lost the recovery bucket or kept a key: %+v, %v", archived, err)
	}
	for name, client := range map[string]*minio.Client{"previous": clientNew, "current": currentClient, "other-database": clientB} {
		if _, err := getObject(t, client, orders.Bucket, "dumps/orders-1.sql.gz"); err == nil {
			t.Fatalf("%s key can read an archived dump", name)
		} else {
			accessDenied(t, err)
		}
	}
	if _, _, err := RotateScope(t.Context(), "s3-test", "orders", time.Hour, "console"); !errors.Is(err, ErrScopeArchived) {
		t.Fatalf("rotating an archived scope returned %v", err)
	}
	if _, _, _, err := CreateScope(t.Context(), "s3-test", ScopeRequest{Database: orders.Database, Environment: orders.Environment, Permissions: orders.Permissions}, "console"); !errors.Is(err, ErrScopeArchived) {
		t.Fatalf("recreating an archived scope returned %v", err)
	}

	signed, expires, err := RestoreURL(t.Context(), "s3-test", "orders", "dumps/orders-1.sql.gz", 5*time.Minute, "console")
	if err != nil {
		t.Fatal(err)
	}
	if time.Until(expires) > 5*time.Minute || strings.Contains(signed, rotatedSecret) || strings.Contains(signed, ordersSecret) {
		t.Fatalf("restore url expires %s or leaks a key", expires)
	}
	httpClient := &http.Client{}
	getReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, signed, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := httpClient.Do(getReq)
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("presigned GET = %v, %v", err, response)
	}
	body, _ := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if string(body) != "orders dump one" {
		t.Fatalf("presigned GET body = %q", body)
	}
	request, _ := http.NewRequestWithContext(t.Context(), http.MethodPut, signed, bytes.NewReader([]byte("tamper")))
	response, err = httpClient.Do(request)
	if err != nil || response.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("presigned PUT = %v, %v", err, response)
	}
	_ = response.Body.Close()
	for _, target := range []string{signed + "&uploads=", strings.Replace(signed, "dumps/orders-1.sql.gz", "dumps/orders-9.sql.gz", 1)} {
		misusedReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err = httpClient.Do(misusedReq)
		if err != nil || response.StatusCode != http.StatusBadRequest && response.StatusCode != http.StatusForbidden {
			t.Fatalf("misused restore url %q = %v, %v", target, err, response)
		}
		_ = response.Body.Close()
	}
	if _, _, err := RestoreURL(t.Context(), "s3-test", "orders", "dumps/missing.sql.gz", time.Minute, "console"); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("RestoreURL() for a missing object err = %v", err)
	}
	if _, _, err := RestoreURL(t.Context(), "s3-test", "billing", "dumps/billing-1.sql.gz", time.Minute, "console"); err != nil {
		t.Fatalf("RestoreURL() for B err = %v", err)
	}
	auditLog := readAudit(t)
	if strings.Contains(auditLog, "X-Amz-Signature") {
		t.Fatal("audit log leaks a presigned url")
	}
	if !strings.Contains(auditLog, `"action":"restore-url.issue"`) {
		t.Fatal("audit log lacks restore-url.issue")
	}
}

func TestEnvironmentsAndPublicURL(t *testing.T) {
	useTempState(t)
	configured := testRepository()
	if err := Save(configured); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := SetEnvironments(ctx, configured.Name, []Environment{{Name: "prod", Datastore: "phoenix"}, {Name: "prod", Datastore: "other"}}, "admin"); err == nil || !strings.Contains(err.Error(), "more than once") {
		t.Fatalf("duplicate environment err = %v", err)
	}
	if _, err := SetEnvironments(ctx, configured.Name, []Environment{{Name: "prod", Datastore: "../etc"}}, "admin"); err == nil {
		t.Fatal("environment with an invalid datastore accepted")
	}
	r, err := SetEnvironments(ctx, configured.Name, []Environment{{Name: "prod", Datastore: "phoenix", Namespace: "dbs", BackupType: "ct"}}, "admin")
	if err != nil || len(r.Environments) != 1 {
		t.Fatalf("SetEnvironments() = %+v, %v", r.Environments, err)
	}
	for _, bad := range []string{"phoenix-pbs.sgl.com:6443", "ftp://x", "https://x/bucket", "https://u:p@x", "https://x?y=1", "https://x#f"} {
		broken := r
		broken.PublicURL = bad
		if Validate(broken) == nil {
			t.Errorf("Validate accepted public_url %q", bad)
		}
	}
	normalized := r
	normalized.PublicURL = "https://phoenix-pbs.sgl.com:6443/"
	if err := Save(normalized); err != nil {
		t.Fatal(err)
	}
	if stored, _, _ := Load(configured.Name); stored.PublicURL != "https://phoenix-pbs.sgl.com:6443" {
		t.Fatalf("stored public_url = %q", stored.PublicURL)
	}
	if _, _, _, err := CreateScope(ctx, configured.Name, ScopeRequest{Database: "orders", Environment: "prod"}, "console"); err != nil {
		t.Fatal(err)
	}
	stored, _, _ := Load(configured.Name)
	for _, b := range stored.Config.Buckets {
		if b.Name == "db-orders" && (b.Datastore != "phoenix" || b.Namespace != "dbs" || b.BackupType != "ct") {
			t.Fatalf("scope bucket = %+v, want the environment's storage", b)
		}
	}
}

func TestRestoreURLUsesPublicURLForWildcardListener(t *testing.T) {
	configured := testRepository()
	configured.ListenAddr = "0.0.0.0:0"
	inst := startTestRepository(t, configured)
	scope, secret, _, err := CreateScope(t.Context(), configured.Name, ScopeRequest{Database: "orders", Environment: "prod"}, "console")
	if err != nil {
		t.Fatal(err)
	}
	if err := putObject(t, s3Client(t, inst, scope.AccessKey, secret), scope.Bucket, "dumps/orders-1.sql.gz", "orders dump one"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := RestoreURL(t.Context(), configured.Name, "orders", "dumps/orders-1.sql.gz", time.Minute, "console"); !errors.Is(err, ErrPublicURLRequired) {
		t.Fatalf("RestoreURL() behind a wildcard listener err = %v, want ErrPublicURLRequired", err)
	}
	r, _, _ := Load(configured.Name)
	r.PublicURL = "https://phoenix-pbs.sgl.com:6443"
	if err := Apply(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	if instanceFor(configured.Name) != inst {
		t.Fatal("setting public_url restarted the listener")
	}
	signed, _, err := RestoreURL(t.Context(), configured.Name, "orders", "dumps/orders-1.sql.gz", time.Minute, "console")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(signed, "https://phoenix-pbs.sgl.com:6443/db-orders/dumps/orders-1.sql.gz?") {
		t.Fatalf("restore url = %s", signed)
	}
}

func instanceFor(name string) *instance {
	mgr.mu.RLock()
	defer mgr.mu.RUnlock()
	return mgr.instances[name]
}
