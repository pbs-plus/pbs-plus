package operator

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/database"
	"github.com/pbs-plus/pbs-plus/internal/mtls"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/dynamicinformer"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
)

func TestParseDatabaseTargetCNPGAndMariaDB(t *testing.T) {
	cnpg := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "DatabaseBackupTarget",
			"metadata": map[string]any{
				"name":       "prod-pg",
				"namespace":  "databases",
				"generation": int64(2),
			},
			"spec": map[string]any{
				"engine": "postgresql",
				"connection": map[string]any{
					"host": "prod-pg-rw",
					"caSecretRef": map[string]any{
						"name": "prod-pg-ca",
					},
				},
				"credentials": map[string]any{
					"secretName": "prod-pg-superuser",
				},
			},
		},
	}

	pgInfo := ParseDatabaseTarget(cnpg)
	if pgInfo.ValidationErr != "" {
		t.Fatalf("unexpected validation error for CNPG CR: %s", pgInfo.ValidationErr)
	}
	if pgInfo.Port != 5432 || pgInfo.TLSMode != "verify-ca" || pgInfo.CASecretKey != "ca.crt" {
		t.Fatalf("unexpected CNPG defaults: %+v", pgInfo)
	}
	if pgInfo.UsernameKey != "username" || pgInfo.PasswordKey != "password" || pgInfo.Scope != "server" {
		t.Fatalf("unexpected credential/scope defaults: %+v", pgInfo)
	}

	mariadb := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "DatabaseBackupTarget",
			"metadata": map[string]any{
				"name":      "app-mariadb",
				"namespace": "databases",
			},
			"spec": map[string]any{
				"engine": "mariadb",
				"connection": map[string]any{
					"host":    "mariadb-primary",
					"tlsMode": "disabled",
				},
				"credentials": map[string]any{
					"secretName":  "mariadb-root",
					"username":    "root",
					"passwordKey": "password",
				},
				"backup": map[string]any{
					"scope":    "database",
					"database": "app",
				},
				"client": map[string]any{
					"image":         "mariadb:11.4",
					"versionPolicy": "strict",
				},
				"staging": map[string]any{
					"storageClassName": "fast-ssd",
					"size":             "20Gi",
				},
				"worker": map[string]any{
					"podLabels": map[string]any{
						"backup-client": "true",
					},
				},
			},
		},
	}

	mariaInfo := ParseDatabaseTarget(mariadb)
	if mariaInfo.ValidationErr != "" {
		t.Fatalf("unexpected validation error for MariaDB CR: %s", mariaInfo.ValidationErr)
	}
	if mariaInfo.Port != 3306 || mariaInfo.Username != "root" || mariaInfo.VersionPolicy != "strict" {
		t.Fatalf("unexpected MariaDB parsed fields: %+v", mariaInfo)
	}
	drive := DatabaseTargetDrive(mariaInfo)
	if drive.Letter != "db/databases/app-mariadb" || drive.Type != "Kubernetes MariaDB" || drive.FileSystem != "database:app" {
		t.Fatalf("unexpected drive info: %+v", drive)
	}

	invalid := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "DatabaseBackupTarget",
			"metadata": map[string]any{
				"name":      "bad-cr",
				"namespace": "databases",
			},
			"spec": map[string]any{
				"engine": "postgresql",
				"connection": map[string]any{
					"host":    "db",
					"tlsMode": "bogus",
				},
				"credentials": map[string]any{},
				"backup": map[string]any{
					"scope": "database",
				},
				"client": map[string]any{
					"dir": "relative/bin",
				},
				"staging": map[string]any{
					"storageClassName": "gp3",
				},
			},
		},
	}

	badInfo := ParseDatabaseTarget(invalid)
	for _, want := range []string{"secretName", "spec.backup.database", "absolute", "tlsMode", "spec.staging.size"} {
		if !strings.Contains(badInfo.ValidationErr, want) {
			t.Fatalf("expected validation error containing %q, got %q", want, badInfo.ValidationErr)
		}
	}
}

func TestBuildDatabaseWorkerPodSecurityAndBinaryInjection(t *testing.T) {
	cfg := WorkerPodConfig{
		Image:              "ghcr.io/pbs-plus/pbs-plus-operator:v1.0.0",
		RelayAdvertiseAddr: "pbs-plus-operator.pbs-plus-operator.svc:9443",
		RelayCAFingerprint: "abcdef0123456789",
	}

	// Custom pinned client image injects copy-operator-binary initContainer.
	pod := BuildDatabaseWorkerPod(cfg, DatabaseWorkerPodOptions{
		Target: DatabaseTargetInfo{
			Namespace:          "databases",
			Name:               "prod-pg",
			Engine:             DBEnginePostgreSQL,
			Host:               "prod-pg-rw",
			Port:               5432,
			TLSMode:            "verify-ca",
			CASecretName:       "prod-pg-ca",
			CASecretKey:        "ca.crt",
			SecretName:         "prod-pg-superuser",
			UsernameKey:        "username",
			PasswordKey:        "password",
			Scope:              "database",
			Database:           "app",
			ClientImage:        "postgres:16-alpine",
			VersionPolicy:      "strict",
			ServiceAccountName: "db-backup-sa",
			PodLabels: map[string]string{
				"team":         "data",
				ManagedByLabel: "user-attempt-override",
			},
		},
		BackupID:       "pg-job-1",
		SessionHash:    "0123456789abcdef",
		StagingPVCName: "pbs-pvc-0123456789abcdef",
	})

	if pod.Labels[ManagedByLabel] != ManagedByValue || pod.Labels["team"] != "data" {
		t.Fatalf("unexpected worker pod labels: %+v", pod.Labels)
	}
	if pod.Spec.ServiceAccountName != "db-backup-sa" {
		t.Fatalf("ServiceAccountName = %q, want db-backup-sa", pod.Spec.ServiceAccountName)
	}
	if len(pod.Spec.InitContainers) != 1 || pod.Spec.InitContainers[0].Name != "copy-operator-binary" {
		t.Fatalf("expected copy-operator-binary initContainer, got %+v", pod.Spec.InitContainers)
	}
	c := pod.Spec.Containers[0]
	if c.Image != "postgres:16-alpine" || len(c.Command) != 1 || c.Command[0] != WorkerBinDir+"/pbs-plus-operator" {
		t.Fatalf("unexpected custom image container setup: image=%q cmd=%v", c.Image, c.Command)
	}
	if c.SecurityContext.RunAsNonRoot == nil || !*c.SecurityContext.RunAsNonRoot {
		t.Fatal("DB worker must run non-root")
	}
	if c.SecurityContext.ReadOnlyRootFilesystem == nil || !*c.SecurityContext.ReadOnlyRootFilesystem {
		t.Fatal("DB worker must use read-only root filesystem")
	}
	if len(c.SecurityContext.Capabilities.Add) != 0 {
		t.Fatalf("DB worker must not add capabilities: %+v", c.SecurityContext.Capabilities.Add)
	}
	if !slices.Contains(c.Args, "--db-version-policy=strict") || !slices.Contains(c.Args, "--db-ca-file="+WorkerDBCADir+"/ca.crt") {
		t.Fatalf("missing expected DB args: %v", c.Args)
	}

	// Default bundled image skips initContainer.
	bundledPod := BuildDatabaseWorkerPod(cfg, DatabaseWorkerPodOptions{
		Target: DatabaseTargetInfo{
			Namespace:     "databases",
			Name:          "prod-maria",
			Engine:        DBEngineMariaDB,
			Host:          "mariadb",
			Port:          3306,
			TLSMode:       "disabled",
			SecretName:    "mariadb-creds",
			Username:      "root",
			PasswordKey:   "password",
			Scope:         "server",
			VersionPolicy: "bestEffort",
		},
		BackupID:    "maria-job-1",
		SessionHash: "fedcba9876543210",
	})
	if len(bundledPod.Spec.InitContainers) != 0 || len(bundledPod.Spec.Containers[0].Command) != 0 {
		t.Fatalf("bundled image should not inject binary: init=%+v cmd=%v", bundledPod.Spec.InitContainers, bundledPod.Spec.Containers[0].Command)
	}
}

func TestTargetTrackerTracksDatabaseBackupTargets(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cs := fake.NewSimpleClientset()
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		DatabaseBackupTargetGVR: "DatabaseBackupTargetList",
	}, &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "DatabaseBackupTarget",
			"metadata": map[string]any{
				"name":      "prod-pg",
				"namespace": "databases",
			},
			"spec": map[string]any{
				"engine": "postgresql",
				"connection": map[string]any{
					"host": "prod-pg-rw",
				},
				"credentials": map[string]any{
					"secretName": "prod-pg-superuser",
				},
			},
		},
	})

	pvcFactory := informers.NewSharedInformerFactory(cs, 0)
	pvcInformer := pvcFactory.Core().V1().PersistentVolumeClaims()
	dynFactory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(dyn, 0, metav1.NamespaceAll, nil)
	dbInformer := dynFactory.ForResource(DatabaseBackupTargetGVR)

	var (
		mu         sync.Mutex
		lastSynced []fswire.DriveInfo
	)
	tracker := NewTargetTracker(pvcInformer.Lister(), func(_ context.Context, drives []fswire.DriveInfo) error {
		mu.Lock()
		lastSynced = drives
		mu.Unlock()
		return nil
	})
	tracker.debounceDelay = 50 * time.Millisecond
	tracker.ConfigureDatabaseTargets(dbInformer.Lister(), nil)

	if _, err := pvcInformer.Informer().AddEventHandler(tracker.EventHandler()); err != nil {
		t.Fatal(err)
	}
	if _, err := dbInformer.Informer().AddEventHandler(tracker.DatabaseTargetEventHandler()); err != nil {
		t.Fatal(err)
	}

	pvcFactory.Start(ctx.Done())
	dynFactory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), pvcInformer.Informer().HasSynced, dbInformer.Informer().HasSynced) {
		t.Fatal("cache sync failed")
	}

	done := make(chan struct{})
	go func() {
		tracker.Run(ctx, 1)
		close(done)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(lastSynced)
		mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	if st := tracker.CheckStatus("db/databases/prod-pg"); st.Reachable == nil || !*st.Reachable {
		t.Fatalf("expected db target reachable, got %+v", st)
	}
	if st := tracker.CheckStatus("db/databases/missing"); st.Reachable == nil || *st.Reachable {
		t.Fatalf("expected missing db target unreachable, got %+v", st)
	}

	cancel()
	<-done
}

func TestSessionManagerDatabaseStagingPVCCleanupAndTerminationMessage(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewSimpleClientset()
	sm := NewSessionManager(cs, nil, func() WorkerPodConfig {
		return WorkerPodConfig{
			Image:              "ghcr.io/pbs-plus/pbs-plus-operator:v1.0.0",
			RelayAdvertiseAddr: "pbs-plus-operator.pbs-plus-operator.svc:9443",
			RelayCAFingerprint: "abcdef0123456789",
		}
	})
	sm.podPollInterval = 10 * time.Millisecond
	sm.ConfigureDatabase(func(key string) (DatabaseTargetInfo, bool) {
		if key != "db/databases/prod-pg" {
			return DatabaseTargetInfo{}, false
		}
		return DatabaseTargetInfo{
			Namespace:           "databases",
			Name:                "prod-pg",
			Engine:              DBEnginePostgreSQL,
			Host:                "prod-pg-rw",
			Port:                5432,
			TLSMode:             "disable",
			SecretName:          "prod-pg-creds",
			UsernameKey:         "username",
			PasswordKey:         "password",
			Scope:               "server",
			StagingStorageClass: "fast-ssd",
			StagingSize:         "10Gi",
		}, true
	}, nil)

	go func() {
		for range 50 {
			pods, err := cs.CoreV1().Pods("databases").List(ctx, metav1.ListOptions{})
			if err == nil && len(pods.Items) == 1 {
				pod := pods.Items[0].DeepCopy()
				pod.Status.Phase = corev1.PodFailed
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{
					{
						Name: WorkerContainerName,
						State: corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{
								ExitCode: 1,
								Reason:   "Error",
								Message:  "strict version policy rejected postgresql client 18.0 for postgresql server 16.4",
							},
						},
					},
				}
				_, _ = cs.CoreV1().Pods("databases").UpdateStatus(ctx, pod, metav1.UpdateOptions{})
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()

	_, err := sm.StartBackup(ctx, fswire.BackupReq{BackupID: "job-db-fail", Drive: "db/databases/prod-pg"})
	if err == nil || !strings.Contains(err.Error(), "strict version policy rejected") {
		t.Fatalf("expected termination message in error, got: %v", err)
	}

	pvcs, listErr := cs.CoreV1().PersistentVolumeClaims("databases").List(ctx, metav1.ListOptions{})
	if listErr != nil || len(pvcs.Items) != 0 {
		t.Fatalf("expected staging PVC rolled back, listErr=%v pvcs=%d", listErr, len(pvcs.Items))
	}
	if _, getErr := cs.CoreV1().Pods("databases").Get(ctx, "pbs-db-missing", metav1.GetOptions{}); !k8serrors.IsNotFound(getErr) {
		t.Fatalf("unexpected get error: %v", getErr)
	}
}

func TestRunDatabaseWorkerLoopback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Create fake PostgreSQL client tools simulating server 16.4 and client 16.4.
	binDir := t.TempDir()
	script := `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "pg_dump (PostgreSQL) 16.4"
  exit 0
fi
case "$*" in
  *"SHOW server_version"*)
    echo "16.4"
    ;;
  *"SELECT datname FROM pg_database"*)
    echo "appdb"
    ;;
  *)
    echo "CREATE TABLE users (id int);"
    ;;
esac
`
	for _, tool := range []string{"pg_dump", "pg_dumpall", "psql"} {
		p := filepath.Join(binDir, tool)
		if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	secretDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(secretDir, "username"), []byte("postgres\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretDir, "password"), []byte("topsecret\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	certDir := t.TempDir()
	srvCertPath, srvKeyPath, caCertPath, caKeyPath, err := mtls.EnsureLocalCAAndServerCert(certDir, "PBS Test", "PBS Test CA", 2048, 30)
	if err != nil {
		t.Fatal(err)
	}
	caCertPEM := mustReadFile(t, caCertPath)
	caKeyPEM := mustReadFile(t, caKeyPath)
	csrPEM, clientKeyPEM, err := mtls.GenerateCSR("test-cluster", 2048)
	if err != nil {
		t.Fatal(err)
	}
	clientCertPEM, err := mtls.SignCSR(caCertPEM, caKeyPEM, csrPEM, 30, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	if err != nil {
		t.Fatal(err)
	}
	clientTLS, err := mtls.BuildClientTLS(clientCertPEM, clientKeyPEM, caCertPEM, nil)
	if err != nil {
		t.Fatal(err)
	}
	serverTLS, err := mtls.BuildServerTLS(srvCertPath, srvKeyPath, caCertPath, "", []string{"pbsarpc"}, tls.RequireAndVerifyClientCert, true)
	if err != nil {
		t.Fatal(err)
	}

	agentsMgr := arpc.NewAgentsManager()
	backupID := "db-loopback-job"
	streamID := "test-cluster|" + backupID
	agentsMgr.Expect(streamID)

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	arpcAddr := ln.Addr().String()
	_ = ln.Close()
	go func() {
		_ = arpc.ListenAndServe(ctx, arpcAddr, agentsMgr, serverTLS, arpc.NewRouter())
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		dialer := net.Dialer{Timeout: 100 * time.Millisecond}
		c, dErr := dialer.DialContext(ctx, "tcp", arpcAddr)
		if dErr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	cs := fake.NewSimpleClientset()
	sm := NewSessionManager(cs, nil, func() WorkerPodConfig { return WorkerPodConfig{} })
	sess := &backupSession{
		backupID:      backupID,
		sessionHash:   "0123456789abcdef",
		namespace:     "databases",
		isDatabase:    true,
		workerPodName: "pbs-db-0123456789abcdef",
		workerPodUID:  "uid-db-worker",
		podCreatedCh:  make(chan struct{}),
		readyCh:       make(chan struct{}),
	}
	close(sess.podCreatedCh)
	sm.mu.Lock()
	sm.sessions[backupID] = sess
	sm.mu.Unlock()

	verifier := staticTokenVerifier(func(_ string) (VerifiedWorkerIdentity, error) {
		return VerifiedWorkerIdentity{
			Namespace: "databases",
			PodName:   "pbs-db-0123456789abcdef",
			PodUID:    "uid-db-worker",
		}, nil
	})
	relay, err := NewRelay("127.0.0.1:0", verifier, sm, func(dialCtx context.Context) (net.Conn, error) {
		d := &tls.Dialer{NetDialer: &net.Dialer{Timeout: 5 * time.Second}, Config: clientTLS.Clone()}
		d.Config.NextProtos = []string{"pbsarpc"}
		return d.DialContext(dialCtx, "tcp", arpcAddr)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := relay.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = relay.Close() }()

	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("bound-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	termLog := filepath.Join(t.TempDir(), "termination-log")

	workerDone := make(chan error, 1)
	go func() {
		workerDone <- RunDatabaseWorker(ctx, DatabaseWorkerRuntimeConfig{
			RelayAddr:          relay.Addr(),
			RelayCAFingerprint: relay.CAFingerprint(),
			BackupID:           backupID,
			ReadMode:           "standard",
			TokenFile:          tokFile,
			Version:            "v1.0.0-test",
			StagingDir:         t.TempDir(),
			Engine:             DBEnginePostgreSQL,
			Host:               "127.0.0.1",
			Port:               5432,
			TLSMode:            "disable",
			Scope:              "database",
			Database:           "appdb",
			SecretDir:          secretDir,
			UsernameKey:        "username",
			PasswordKey:        "password",
			ClientDir:          binDir,
			VersionPolicy:      "bestEffort",
			TerminationLogPath: termLog,
			selectBundle: func(context.Context, database.Target, string, string, io.Writer) (database.ClientBundle, database.ServerVersion, error) {
				return database.ClientBundle{
					Engine:            database.EnginePostgreSQL,
					Family:            database.FamilyPostgreSQL,
					Directory:         binDir,
					Version:           "16.4",
					DumpProgram:       filepath.Join(binDir, "pg_dump"),
					ServerDumpProgram: filepath.Join(binDir, "pg_dumpall"),
					RestoreProgram:    filepath.Join(binDir, "psql"),
				}, database.ServerVersion{Raw: "16.4", Major: 16, Minor: 4, Family: database.FamilyPostgreSQL}, nil
			},
		})
	}()

	select {
	case <-sess.readyCh:
	case wErr := <-workerDone:
		t.Fatalf("database worker exited before connecting: %v", wErr)
	case <-ctx.Done():
		t.Fatal("timed out waiting for database worker relay bridge")
	}

	var pipe *arpc.StreamPipe
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if p, ok := agentsMgr.GetStreamPipe(streamID); ok {
			pipe = p
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if pipe == nil {
		t.Fatalf("expected stream pipe for %s", streamID)
	}
	defer pipe.Close()

	// Read /manifest.json and /dump.sql over the bridged agentfs aRPC stream!
	for _, wantFile := range []struct {
		path    string
		snippet string
	}{
		{"/manifest.json", `"database": "appdb"`},
		{"/dump.sql", "CREATE TABLE users"},
	} {
		rawOpen, err := pipe.CallData(ctx, "OpenFile", &fswire.OpenFileReq{Path: wantFile.path, Flag: os.O_RDONLY})
		if err != nil {
			t.Fatalf("OpenFile %s: %v", wantFile.path, err)
		}
		var handle fswire.FileHandleID
		if err := cbor.Unmarshal(rawOpen, &handle); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 4096)
		n, err := pipe.CallBinary(ctx, "ReadAt", &fswire.ReadAtReq{HandleID: handle, Offset: 0, Length: len(buf)}, buf)
		if err != nil {
			t.Fatalf("ReadAt %s: %v", wantFile.path, err)
		}
		if !strings.Contains(string(buf[:n]), wantFile.snippet) {
			t.Fatalf("%s contents = %q, want substring %q", wantFile.path, string(buf[:n]), wantFile.snippet)
		}
		_, _ = pipe.CallMessage(ctx, "Close", &fswire.CloseReq{HandleID: handle})
	}

	sess.closeBridge()
	select {
	case wErr := <-workerDone:
		if wErr != nil {
			t.Fatalf("worker returned error: %v", wErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not exit after bridge close")
	}
}

func TestParseDatabaseTargetNormalizesTLSModes(t *testing.T) {
	cases := []struct {
		name     string
		engine   string
		tlsMode  string
		wantMode string
		wantErr  bool
	}{
		{name: "mariadb disable alias", engine: DBEngineMariaDB, tlsMode: "disable", wantMode: "disabled"},
		{name: "mariadb require alias", engine: DBEngineMariaDB, tlsMode: "require", wantMode: "required"},
		{name: "mariadb verify-full alias", engine: DBEngineMariaDB, tlsMode: "verify-full", wantMode: "verify-identity"},
		{name: "mysql disable alias", engine: DBEngineMySQL, tlsMode: "disable", wantMode: "disabled"},
		{name: "mysql verify-ca alias", engine: DBEngineMySQL, tlsMode: "verify-ca", wantMode: "verify_ca"},
		{name: "mysql verify-full alias", engine: DBEngineMySQL, tlsMode: "verify-full", wantMode: "verify_identity"},
		{name: "postgres disabled alias", engine: DBEnginePostgreSQL, tlsMode: "disabled", wantMode: "disable"},
		{name: "postgres required alias", engine: DBEnginePostgreSQL, tlsMode: "required", wantMode: "require"},
		{name: "postgres verify_identity alias", engine: DBEnginePostgreSQL, tlsMode: "verify_identity", wantMode: "verify-full"},
		{name: "invalid tls mode", engine: DBEngineMariaDB, tlsMode: "bogus", wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obj := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "pbs-plus.io/v1alpha1",
					"kind":       "DatabaseBackupTarget",
					"metadata": map[string]any{
						"name":      "db-test",
						"namespace": "databases",
					},
					"spec": map[string]any{
						"engine": tc.engine,
						"connection": map[string]any{
							"host":    "db.databases.svc",
							"tlsMode": tc.tlsMode,
						},
						"credentials": map[string]any{
							"secretName": "db-creds",
						},
					},
				},
			}

			got := ParseDatabaseTarget(obj)
			if tc.wantErr {
				if got.ValidationErr == "" {
					t.Fatalf("expected validation error for tlsMode %q", tc.tlsMode)
				}
				return
			}
			if got.ValidationErr != "" {
				t.Fatalf("unexpected validation error for %s/%s: %s", tc.engine, tc.tlsMode, got.ValidationErr)
			}
			if got.TLSMode != tc.wantMode {
				t.Fatalf("TLSMode = %q, want %q", got.TLSMode, tc.wantMode)
			}
		})
	}
}
