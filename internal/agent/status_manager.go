package agent

import (
	"encoding/json"
	"os"
	"time"

	"github.com/gofrs/flock"

	"github.com/pbs-plus/pbs-plus/internal/log"
)

const sessionFilePerm = 0o644

type sessionRecord struct {
	JobID     string    `json:"job_id"`
	StartTime time.Time `json:"start_time"`
}

type sessionStore struct {
	filePath       string
	fileLock       *flock.Flock
	wakeLockPrefix string
}

func newSessionStore(filePath, lockPath, wakeLockPrefix string) *sessionStore {
	return &sessionStore{
		filePath:       filePath,
		fileLock:       flock.New(lockPath),
		wakeLockPrefix: wakeLockPrefix,
	}
}

func (s *sessionStore) update(fn func(map[string]*sessionRecord)) error {
	if err := s.fileLock.Lock(); err != nil {
		return err
	}
	defer func() {
		if err := s.fileLock.Unlock(); err != nil {
			log.Error(err, "")
		}
	}()

	sessions := make(map[string]*sessionRecord)
	data, err := os.ReadFile(s.filePath)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if err == nil {
		if err := json.Unmarshal(data, &sessions); err != nil {
			sessions = make(map[string]*sessionRecord)
		}
	}

	fn(sessions)

	newData, err := json.MarshalIndent(sessions, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.filePath, newData, sessionFilePerm)
}

func (s *sessionStore) read() (map[string]*sessionRecord, error) {
	if err := s.fileLock.Lock(); err != nil {
		return nil, err
	}
	defer func() {
		if err := s.fileLock.Unlock(); err != nil {
			log.Error(err, "")
		}
	}()

	sessions := make(map[string]*sessionRecord)
	data, err := os.ReadFile(s.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return sessions, nil
		}
		return nil, err
	}
	if err := json.Unmarshal(data, &sessions); err != nil {
		return nil, err
	}
	return sessions, nil
}

func (s *sessionStore) start(jobID string) error {
	if err := s.update(func(sessions map[string]*sessionRecord) {
		sessions[jobID] = &sessionRecord{
			JobID:     jobID,
			StartTime: time.Now(),
		}
	}); err != nil {
		return err
	}
	acquireWakeLock(s.wakeLockPrefix + jobID)
	return nil
}

func (s *sessionStore) end(jobID string) error {
	err := s.update(func(sessions map[string]*sessionRecord) {
		delete(sessions, jobID)
	})
	releaseWakeLock(s.wakeLockPrefix + jobID)
	return err
}

func (s *sessionStore) hasActiveForJob(jobID string) (bool, error) {
	sessions, err := s.read()
	if err != nil {
		return false, err
	}
	_, exists := sessions[jobID]
	return exists, nil
}

func (s *sessionStore) clearAll() error {
	releaseWakeLockPrefix(s.wakeLockPrefix)
	return s.update(func(sessions map[string]*sessionRecord) {
		clear(sessions)
	})
}

type BackupStore struct {
	store *sessionStore
}

func (bs *BackupStore) StartBackup(jobID string) error {
	return bs.store.start(jobID)
}

func (bs *BackupStore) EndBackup(jobID string) error {
	return bs.store.end(jobID)
}

func (bs *BackupStore) HasActiveBackupForJob(job string) (bool, error) {
	return bs.store.hasActiveForJob(job)
}

func (bs *BackupStore) ClearAll() error {
	return bs.store.clearAll()
}
