//go:build linux

package coredb

import "testing"

func TestNotificationBatchWritesRollbackOnJobFailure(t *testing.T) {
	db := openTestCoreStore(t)

	err := db.CreateNotificationBatchWithJobs(
		NotificationBatch{Name: "tx-create", WaitTimeoutSecs: 300},
		[]NotificationBatchJob{
			{BatchName: "tx-create", JobType: "backup", JobID: "j1"},
			{BatchName: "tx-create", JobType: "invalid-check", JobID: "j2"},
		},
	)
	if err == nil {
		t.Fatalf("expected CHECK constraint failure from CreateNotificationBatchWithJobs")
	}
	if _, err := db.GetNotificationBatch("tx-create"); err == nil {
		t.Fatalf("expected CreateNotificationBatchWithJobs rollback to leave no batch")
	}

	if err := db.CreateNotificationBatchWithJobs(
		NotificationBatch{Name: "tx-update", WaitTimeoutSecs: 300},
		[]NotificationBatchJob{
			{BatchName: "tx-update", JobType: "backup", JobID: "orig"},
		},
	); err != nil {
		t.Fatalf("seed batch: %v", err)
	}

	err = db.UpdateNotificationBatchWithJobs(
		NotificationBatch{Name: "tx-update", Comment: "should-rollback", WaitTimeoutSecs: 300},
		[]NotificationBatchJob{
			{BatchName: "tx-update", JobType: "backup", JobID: "new"},
			{BatchName: "tx-update", JobType: "backup", JobID: "new"},
		},
	)
	if err == nil {
		t.Fatalf("expected PK constraint failure from UpdateNotificationBatchWithJobs")
	}
	jobs, err := db.GetBatchJobs("tx-update")
	if err != nil {
		t.Fatalf("GetBatchJobs: %v", err)
	}
	if len(jobs) != 1 || jobs[0].JobID != "orig" {
		t.Fatalf("jobs after rolled-back update = %+v, want [orig]", jobs)
	}
	batch, err := db.GetNotificationBatch("tx-update")
	if err != nil {
		t.Fatalf("GetNotificationBatch: %v", err)
	}
	if batch.Comment != "" {
		t.Fatalf("batch comment after rolled-back update = %q, want empty", batch.Comment)
	}
}
