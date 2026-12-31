package agent

type RestoreStore struct {
	store *sessionStore
}

func (bs *RestoreStore) StartRestore(jobID string) error {
	return bs.store.start(jobID)
}

func (bs *RestoreStore) EndRestore(jobID string) error {
	return bs.store.end(jobID)
}

func (bs *RestoreStore) HasActiveRestoreForJob(job string) (bool, error) {
	return bs.store.hasActiveForJob(job)
}
