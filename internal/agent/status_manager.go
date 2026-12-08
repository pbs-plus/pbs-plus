package agent

import (
	"encoding/json"
	"os"
	"time"

	"github.com/gofrs/flock"

	"github.com/pbs-plus/pbs-plus/internal/log"
)

type BackupSessionData struct {
	JobID     string    `json:"job_id"`
	StartTime time.Time `json:"start_time"`
}

type BackupStore struct {
	filePath string
	fileLock *flock.Flock
}

func (bs *BackupStore) updateSessions(fn func(map[string]*BackupSessionData)) error {
	if err := bs.fileLock.Lock(); err != nil {
		return err
	}
	defer func() {
		if err := bs.fileLock.Unlock(); err != nil {
			log.Error(err, "")
		}
	}()

	sessions := make(map[string]*BackupSessionData)
	data, err := os.ReadFile(bs.filePath)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if err == nil {
		if err := json.Unmarshal(data, &sessions); err != nil {
			sessions = make(map[string]*BackupSessionData)
		}
	}

	fn(sessions)

	newData, err := json.MarshalIndent(sessions, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(bs.filePath, newData, 0644)
}

func (bs *BackupStore) StartBackup(jobID string) error {
	if err := bs.updateSessions(func(sessions map[string]*BackupSessionData) {
		sessions[jobID] = &BackupSessionData{
			JobID:     jobID,
			StartTime: time.Now(),
		}
	}); err != nil {
		return err
	}
	acquireWakeLock("backup:" + jobID)
	return nil
}

func (bs *BackupStore) EndBackup(jobID string) error {
	err := bs.updateSessions(func(sessions map[string]*BackupSessionData) {
		delete(sessions, jobID)
	})
	releaseWakeLock("backup:" + jobID)
	return err
}

func (bs *BackupStore) HasActiveBackupForJob(job string) (bool, error) {
	if err := bs.fileLock.Lock(); err != nil {
		return false, err
	}
	defer func() {
		if err := bs.fileLock.Unlock(); err != nil {
			log.Error(err, "")
		}
	}()

	sessions := make(map[string]*BackupSessionData)
	data, err := os.ReadFile(bs.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	if err := json.Unmarshal(data, &sessions); err != nil {
		return false, err
	}

	_, exists := sessions[job]
	return exists, nil
}

func (bs *BackupStore) ClearAll() error {
	releaseWakeLockPrefix("backup:")

	return bs.updateSessions(func(sessions map[string]*BackupSessionData) {
		for job := range sessions {
			delete(sessions, job)
		}
	})
}
func (bs *BackupStore) HasActiveBackups() (bool, error) {
	if err := bs.fileLock.Lock(); err != nil {
		return false, err
	}
	defer func() {
		if err := bs.fileLock.Unlock(); err != nil {
			log.Error(err, "")
		}
	}()

	sessions := make(map[string]*BackupSessionData)
	data, err := os.ReadFile(bs.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	if err := json.Unmarshal(data, &sessions); err != nil {
		return false, err
	}
	return len(sessions) > 0, nil
}
