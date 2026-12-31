//go:build linux

package restoreapi

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
)

func newAgentRestoreTestApp(t *testing.T, pbsSnapshotsJSON string) (*application.Runtime, *pbsapi.Client) {
	t.Helper()
	restoreTaskDir := tasklog.UseTaskDir(t.TempDir())
	t.Cleanup(restoreTaskDir)

	ctx := context.Background()
	cdb, err := coredb.Initialize(ctx, filepath.Join(t.TempDir(), "core.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cdb.Close() })

	for _, hostName := range []string{"cluster-a", "cluster-b"} {
		if err := cdb.CreateAgentHost(nil, coredb.AgentHost{
			Name:            hostName,
			IP:              "127.0.0.1",
			OperatingSystem: "kubernetes",
		}); err != nil {
			t.Fatal(err)
		}
	}

	for _, tgt := range []coredb.Target{
		{
			Name:       "cluster-a - prod/pvc-src",
			Type:       coredb.TargetTypeFilesystem,
			Access:     coredb.FilesystemAccessAgent,
			AgentHost:  coredb.AgentHost{Name: "cluster-a"},
			VolumeID:   "prod/pvc-src",
			VolumeType: "Kubernetes PVC",
		},
		{
			Name:       "cluster-a - prod/pvc-dst",
			Type:       coredb.TargetTypeFilesystem,
			Access:     coredb.FilesystemAccessAgent,
			AgentHost:  coredb.AgentHost{Name: "cluster-a"},
			VolumeID:   "prod/pvc-dst",
			VolumeType: "Kubernetes PVC",
		},
		{
			Name:       "cluster-a - staging/pvc-other",
			Type:       coredb.TargetTypeFilesystem,
			Access:     coredb.FilesystemAccessAgent,
			AgentHost:  coredb.AgentHost{Name: "cluster-a"},
			VolumeID:   "staging/pvc-other",
			VolumeType: "Kubernetes PVC",
		},
		{
			Name:       "cluster-b - prod/foreign",
			Type:       coredb.TargetTypeFilesystem,
			Access:     coredb.FilesystemAccessAgent,
			AgentHost:  coredb.AgentHost{Name: "cluster-b"},
			VolumeID:   "prod/foreign",
			VolumeType: "Kubernetes PVC",
		},
	} {
		if err := cdb.CreateTarget(nil, tgt); err != nil {
			t.Fatal(err)
		}
	}

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(pbsSnapshotsJSON))
	}))
	t.Cleanup(srv.Close)

	pbsClient := pbsapi.New(srv.URL, &tls.Config{InsecureSkipVerify: true})
	app := &application.Runtime{
		Ctx:     ctx,
		CoreDB:  cdb,
		Restore: application.NewRestoreService(cdb),
		Target:  application.NewTargetService(cdb, nil),
	}
	return app, pbsClient
}

func TestAgentRestoreCreateAndStatusEndpoints(t *testing.T) {
	snapsJSON := `{"data":[
		{"backup-type":"host","backup-id":"prod-job","backup-time":100,"files":[{"filename":"cluster-a---prod-pvc-src.mpxar.didx"}]},
		{"backup-type":"host","backup-id":"prod-job","backup-time":250,"files":[{"filename":"cluster-a---prod-pvc-src.mpxar.didx"}]},
		{"backup-type":"host","backup-id":"other-job","backup-time":300,"files":[{"filename":"cluster-a---staging-pvc-other.mpxar.didx"}]}
	]}`
	app, pbsClient := newAgentRestoreTestApp(t, snapsJSON)

	origTrigger := triggerAgentRestore
	t.Cleanup(func() { triggerAgentRestore = origTrigger })

	var triggered []string
	triggerAgentRestore = func(_ context.Context, _ *application.Runtime, id string) error {
		triggered = append(triggered, id)
		return nil
	}

	authReqFn := func(ctx context.Context) (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	}
	createH := AgentRestoreCreateHandler(app, pbsClient, authReqFn)
	statusH := AgentRestoreStatusHandler(app)

	postReq := func(agent string, payload AgentRestoreRequest) *httptest.ResponseRecorder {
		b, _ := json.Marshal(payload)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/plus/agent/restore", bytes.NewReader(b))
		req.Header.Set("X-PBS-Authenticated-Agent", agent)
		rr := httptest.NewRecorder()
		createH.ServeHTTP(rr, req)
		return rr
	}

	// 1. Latest snapshot resolution within same namespace picks backup-time 250.
	rr := postReq("cluster-a", AgentRestoreRequest{
		ID:           "k8s-rr-same-ns",
		Store:        "test",
		DestTarget:   "cluster-a - prod/pvc-dst",
		SourceTarget: "cluster-a - prod/pvc-src",
		Snapshot:     "latest",
		DestSubpath:  "restored",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rr.Code, rr.Body.String())
	}
	var resp AgentRestoreResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Snapshot != "host/prod-job/250" || len(triggered) != 1 || triggered[0] != "k8s-rr-same-ns" {
		t.Fatalf("unexpected create response=%+v triggered=%v", resp, triggered)
	}

	// 2. Idempotent replay does not trigger a duplicate job once active/started.
	wt, err := tasklog.NewWorkerTask("localhost", "restore", "k8s-rr-same-ns")
	if err != nil {
		t.Fatal(err)
	}
	wt.CloseOK()

	if err := app.CoreDB.UpdateRestore(nil, coredb.Restore{
		ID:          "k8s-rr-same-ns",
		Store:       "test",
		Snapshot:    "host/prod-job/250",
		DestTarget:  coredb.Target{Name: "cluster-a - prod/pvc-dst"},
		DestSubpath: "restored",
		History: coredb.JobHistory{
			LastRunUpid:  wt.UPID(),
			LastRunState: "OK",
		},
	}); err != nil {
		t.Fatal(err)
	}
	rrReplay := postReq("cluster-a", AgentRestoreRequest{
		ID:           "k8s-rr-same-ns",
		Store:        "test",
		DestTarget:   "cluster-a - prod/pvc-dst",
		SourceTarget: "cluster-a - prod/pvc-src",
	})
	if rrReplay.Code != http.StatusOK || len(triggered) != 1 {
		t.Fatalf("expected idempotent replay without retrigger, code=%d triggered=%v", rrReplay.Code, triggered)
	}

	// 3. Cross-namespace restore rejected with 403 when source target is not in allowed_source_targets.
	rrDenied := postReq("cluster-a", AgentRestoreRequest{
		ID:           "k8s-rr-cross-denied",
		Store:        "test",
		DestTarget:   "cluster-a - prod/pvc-dst",
		SourceTarget: "cluster-a - staging/pvc-other",
		Snapshot:     "latest",
	})
	if rrDenied.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for unauthorized cross-namespace restore, got %d: %s", rrDenied.Code, rrDenied.Body.String())
	}

	// 4. Cross-namespace restore succeeds when explicitly allowlisted.
	rrAllowed := postReq("cluster-a", AgentRestoreRequest{
		ID:                   "k8s-rr-cross-ok",
		Store:                "test",
		DestTarget:           "cluster-a - prod/pvc-dst",
		SourceTarget:         "cluster-a - staging/pvc-other",
		AllowedSourceTargets: []string{"cluster-a - staging/pvc-other"},
		Snapshot:             "host/other-job/300",
	})
	if rrAllowed.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for allowlisted cross-ns restore, got %d: %s", rrAllowed.Code, rrAllowed.Body.String())
	}

	// 5. Cross-cluster access rejected with 403.
	rrForeign := postReq("cluster-a", AgentRestoreRequest{
		ID:         "k8s-rr-foreign",
		Store:      "test",
		DestTarget: "cluster-b - prod/foreign",
	})
	if rrForeign.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for foreign cluster target, got %d", rrForeign.Code)
	}

	// 6. Status GET endpoint enforces cluster ownership and returns current history.
	reqStatus := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/plus/agent/restore/k8s-rr-same-ns", nil)
	reqStatus.SetPathValue("restore", "k8s-rr-same-ns")
	reqStatus.Header.Set("X-PBS-Authenticated-Agent", "cluster-a")
	rrStat := httptest.NewRecorder()
	statusH.ServeHTTP(rrStat, reqStatus)
	if rrStat.Code != http.StatusOK {
		t.Fatalf("expected 200 status GET, got %d: %s", rrStat.Code, rrStat.Body.String())
	}
	var gotStatus AgentRestoreResponse
	if err := json.Unmarshal(rrStat.Body.Bytes(), &gotStatus); err != nil {
		t.Fatal(err)
	}
	if gotStatus.State != "OK" || gotStatus.UPID != wt.UPID() {
		t.Fatalf("unexpected status response: %+v", gotStatus)
	}

	reqStatusForeign := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/plus/agent/restore/k8s-rr-same-ns", nil)
	reqStatusForeign.SetPathValue("restore", "k8s-rr-same-ns")
	reqStatusForeign.Header.Set("X-PBS-Authenticated-Agent", "cluster-b")
	rrStatForeign := httptest.NewRecorder()
	statusH.ServeHTTP(rrStatForeign, reqStatusForeign)
	if rrStatForeign.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-cluster status GET, got %d", rrStatForeign.Code)
	}

	// 7. DELETE enforces prefix + cluster ownership, deletes job, and is idempotent.
	delReq := func(agent, id string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/plus/agent/restore/"+id, nil)
		req.SetPathValue("restore", id)
		req.Header.Set("X-PBS-Authenticated-Agent", agent)
		rec := httptest.NewRecorder()
		statusH.ServeHTTP(rec, req)
		return rec
	}

	if rec := delReq("cluster-a", "manual-job"); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 deleting non-k8s-rr job, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := delReq("cluster-b", "k8s-rr-same-ns"); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 deleting foreign cluster job, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := delReq("cluster-a", "k8s-rr-same-ns"); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 deleting owned k8s-rr job, got %d: %s", rec.Code, rec.Body.String())
	}

	reqAfterDel := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/plus/agent/restore/k8s-rr-same-ns", nil)
	reqAfterDel.SetPathValue("restore", "k8s-rr-same-ns")
	reqAfterDel.Header.Set("X-PBS-Authenticated-Agent", "cluster-a")
	rrAfterDel := httptest.NewRecorder()
	statusH.ServeHTTP(rrAfterDel, reqAfterDel)
	if rrAfterDel.Code != http.StatusNotFound {
		t.Fatalf("expected 404 after DELETE, got %d: %s", rrAfterDel.Code, rrAfterDel.Body.String())
	}

	if rec := delReq("cluster-a", "k8s-rr-same-ns"); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on idempotent repeat DELETE, got %d: %s", rec.Code, rec.Body.String())
	}
}
