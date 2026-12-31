//go:build linux

package s3repo

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
)

type auditEvent struct {
	Time        string `json:"time"`
	Repository  string `json:"repository"`
	Action      string `json:"action"`
	Actor       string `json:"actor"`
	Database    string `json:"database,omitempty"`
	Environment string `json:"environment,omitempty"`
	AccessKey   string `json:"access_key,omitempty"`
	Detail      string `json:"detail,omitempty"`
}

var auditMu sync.Mutex

// audit appends one JSON line per provisioning action; secret keys and presigned URLs never appear in it.
func audit(repo, actor, action string, scope Scope, detail string) {
	event := auditEvent{
		Time: time.Now().UTC().Format(time.RFC3339), Repository: repo, Action: action, Actor: actor,
		Database: scope.Database, Environment: scope.Environment, AccessKey: scope.AccessKey, Detail: detail,
	}
	line, err := json.Marshal(event) //nolint:gosec
	if err != nil {
		log.Error(err, "s3 provisioning audit")
		return
	}
	auditMu.Lock()
	defer auditMu.Unlock()
	if err := os.MkdirAll(dir(), 0o700); err != nil {
		log.Error(err, "s3 provisioning audit dir")
		return
	}
	file, err := os.OpenFile(filepath.Join(dir(), "audit.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		log.Error(err, "s3 provisioning audit log")
		return
	}
	_, writeErr := file.Write(append(line, '\n'))
	if err := file.Close(); writeErr == nil {
		writeErr = err
	}
	if writeErr != nil {
		log.Error(writeErr, "s3 provisioning audit write")
	}
	log.Info("s3 provisioning "+action, "repository", repo, "actor", actor,
		"database", scope.Database, "environment", scope.Environment, "access_key", scope.AccessKey)
}
