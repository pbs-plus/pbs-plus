//go:build linux

package restoreapi

import (
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
)

func snapshot(id string, time int64, files ...string) pbsapi.Snapshot {
	s := pbsapi.Snapshot{BackupType: "host", BackupID: id, BackupTime: time}
	for _, f := range files {
		s.Files = append(s.Files, pbsapi.SnapshotFile{Filename: f})
	}
	return s
}

func TestRestoreSnapshots(t *testing.T) {
	targets := []coredb.Target{
		{Name: "web.example", Type: coredb.TargetTypeFilesystem},
		{Name: "pg", Type: coredb.TargetTypePostgreSQL},
		{Name: "mail", Type: coredb.TargetTypeDovecot},
	}
	snapshots := []pbsapi.Snapshot{
		snapshot("web", 1, "web-example.pxar.didx", "web-example.mpxar.didx", "index.json.blob"),
		snapshot("db", 3, "pg.pxar.didx"),
		snapshot("mail", 2, "mail.pxar.didx"),
		snapshot("orphan", 4, "gone.pxar.didx"),
	}

	ids := func(list []RestoreSnapshot) []string {
		out := make([]string, len(list))
		for i, s := range list {
			out[i] = s.BackupID
		}
		return out
	}
	equal := func(a, b []string) bool {
		if len(a) != len(b) {
			return false
		}
		for i := range a {
			if a[i] != b[i] {
				return false
			}
		}
		return true
	}

	for _, tc := range []struct {
		dest string
		want []string
	}{
		{"", []string{"orphan", "db", "mail", "web"}},
		{"web.example", []string{"orphan", "web"}},
		{"pg", []string{"db"}},
		{"mail", []string{"mail"}},
	} {
		if got := ids(restoreSnapshots(snapshots, targets, tc.dest)); !equal(got, tc.want) {
			t.Errorf("dest %q: got %v, want %v", tc.dest, got, tc.want)
		}
	}

	all := restoreSnapshots(snapshots, targets, "")
	web := all[len(all)-1]
	if web.SourceTarget != "web.example" || web.Archive != "web-example.mpxar.didx" || web.Value != "host/web/1" {
		t.Errorf("web snapshot = %#v", web)
	}
	if all[0].SourceTarget != "" || all[0].Archive != "gone.pxar.didx" {
		t.Errorf("orphan snapshot = %#v", all[0])
	}
}

func TestRestoreSnapshotsKubernetesTargets(t *testing.T) {
	targets := []coredb.Target{
		{
			Name:       "kind - test-app/rwo-data",
			Type:       coredb.TargetTypeFilesystem,
			Access:     coredb.FilesystemAccessAgent,
			AgentHost:  coredb.AgentHost{Name: "kind"},
			VolumeID:   "test-app/rwo-data",
			VolumeType: "Kubernetes PVC",
		},
		{
			Name:       "kind - db/test-app/pg-prod",
			Type:       coredb.TargetTypeFilesystem,
			Access:     coredb.FilesystemAccessAgent,
			AgentHost:  coredb.AgentHost{Name: "kind"},
			VolumeID:   "db/test-app/pg-prod",
			VolumeType: "Kubernetes PostgreSQL",
		},
		{
			Name:       "kind - db/test-app/mdb-prod",
			Type:       coredb.TargetTypeFilesystem,
			Access:     coredb.FilesystemAccessAgent,
			AgentHost:  coredb.AgentHost{Name: "kind"},
			VolumeID:   "db/test-app/mdb-prod",
			VolumeType: "Kubernetes MariaDB",
		},
		{
			Name: "native-pg",
			Type: coredb.TargetTypePostgreSQL,
		},
	}

	snapshots := []pbsapi.Snapshot{
		snapshot("k8s-pvc", 1, "kind---test-app-rwo-data.mpxar.didx"),
		snapshot("k8s-pg", 2, "kind---db-test-app-pg-prod.pxar.didx"),
		snapshot("k8s-mdb", 3, "kind---db-test-app-mdb-prod.pxar.didx"),
		snapshot("native-pg-job", 4, "native-pg.pxar.didx"),
	}

	ids := func(list []RestoreSnapshot) []string {
		out := make([]string, len(list))
		for i, s := range list {
			out[i] = s.BackupID
		}
		return out
	}

	pvcGot := ids(restoreSnapshots(snapshots, targets, "kind - test-app/rwo-data"))
	if len(pvcGot) != 1 || pvcGot[0] != "k8s-pvc" {
		t.Fatalf("pvc snapshots = %v, want [k8s-pvc]", pvcGot)
	}

	pgGot := ids(restoreSnapshots(snapshots, targets, "kind - db/test-app/pg-prod"))
	if len(pgGot) != 2 || pgGot[0] != "native-pg-job" || pgGot[1] != "k8s-pg" {
		t.Fatalf("k8s pg snapshots = %v, want [native-pg-job k8s-pg]", pgGot)
	}

	mdbGot := ids(restoreSnapshots(snapshots, targets, "kind - db/test-app/mdb-prod"))
	if len(mdbGot) != 1 || mdbGot[0] != "k8s-mdb" {
		t.Fatalf("k8s mariadb snapshots = %v, want [k8s-mdb]", mdbGot)
	}
}
