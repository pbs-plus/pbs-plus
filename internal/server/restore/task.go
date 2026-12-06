//go:build linux

package restore

import (
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
)

type RestoreTask struct {
	*tasklog.WorkerTask
	restore coredb.Restore
}

func restoreWorkerID(job coredb.Restore) string {
	id := strings.TrimSpace(job.ID)
	if id == "" {
		id = job.DestTarget.GetHostname()
	}
	return tasklog.FormatWorkerID(job.Store, "host-", id)
}

func GetRestoreTask(job coredb.Restore) (*RestoreTask, error) {
	wid := restoreWorkerID(job)
	wt, err := tasklog.NewWorkerTask("pbsplus", "reader", wid)
	if err != nil {
		return nil, err
	}

	return &RestoreTask{
		WorkerTask: wt,
		restore:    job,
	}, nil
}

// ReopenRestoreTask reattaches to an existing restore task by UPID.
func ReopenRestoreTask(job coredb.Restore, upid string) (*RestoreTask, error) {
	wt, err := tasklog.ReopenWorkerTask(upid)
	if err != nil {
		return nil, err
	}
	return &RestoreTask{WorkerTask: wt, restore: job}, nil
}

func (t *RestoreTask) WriteString(data string) {
	t.LogString(data)
}

func (t *RestoreTask) CloseOK() {
	t.WorkerTask.CloseOK()
}

func (t *RestoreTask) CloseErr(taskErr error) {
	t.WorkerTask.CloseErr(taskErr)
}

func (t *RestoreTask) CloseWarn(warning int) {
	t.WorkerTask.CloseWarn(uint64(warning))
}

func GenerateRestoreTaskOKFile(job coredb.Restore, additionalData []string) (proxmox.Task, error) {
	wid := restoreWorkerID(job)

	wt, err := tasklog.NewWorkerTask("pbsplusgen-ok", "reader", wid)
	if err != nil {
		return proxmox.Task{}, err
	}

	for _, data := range additionalData {
		wt.LogString(data)
	}

	wt.CloseOK()

	return wt.Task, nil
}
