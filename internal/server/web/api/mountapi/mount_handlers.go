//go:build linux

package mountapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/outpost"
	"github.com/pbs-plus/pbs-plus/internal/server/snapshotmount"
	"github.com/pbs-plus/pbs-plus/internal/server/systemd"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/backupapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

type mountForm struct {
	Datastore  string
	Namespace  string
	BackupType string
	BackupID   string
	BackupTime string
	FileName   string
	Mode       string
	Backend    string
	Outpost    string
	ShareName  string
	MountPath  string
	Force      bool
}

func parseMountForm(r *http.Request) (mountForm, error) {
	f := mountForm{
		Datastore:  validate.DecodePath(r.PathValue("datastore")),
		Namespace:  strings.TrimSpace(r.FormValue("ns")),
		BackupType: strings.TrimSpace(r.FormValue("backup-type")),
		BackupID:   strings.TrimSpace(r.FormValue("backup-id")),
		BackupTime: strings.TrimSpace(r.FormValue("backup-time")),
		FileName:   strings.TrimSpace(r.FormValue("file-name")),
		Mode:       strings.TrimSpace(r.FormValue("mode")),
		Backend:    strings.TrimSpace(r.FormValue("backend")),
		Outpost:    strings.TrimSpace(r.FormValue("outpost")),
		ShareName:  strings.TrimSpace(r.FormValue("share-name")),
		MountPath:  strings.TrimSpace(r.FormValue("mount-path")),
		Force:      r.FormValue("force") == "1" || r.FormValue("force") == "true",
	}
	if err := validate.ValidateDatastore(f.Datastore); err != nil {
		return f, fmt.Errorf("invalid datastore: %w", err)
	}
	if err := validate.ValidateNamespace(f.Namespace); err != nil {
		return f, err
	}
	if f.BackupTime != "" {
		if _, err := time.Parse(time.RFC3339, f.BackupTime); err != nil {
			return f, fmt.Errorf("invalid backup-time format: %w", err)
		}
	}
	if f.BackupType != "" || f.BackupID != "" || f.FileName != "" {
		if err := validate.ValidateBackupType(f.BackupType); err != nil {
			return f, err
		}
		if err := validate.ValidateBackupID(f.BackupID); err != nil {
			return f, err
		}
		if err := validate.ValidateFileName(f.FileName); err != nil {
			return f, err
		}
	}
	if f.Mode != "" && f.Mode != snapshotmount.ModeRO && f.Mode != snapshotmount.ModeRW {
		return f, fmt.Errorf("invalid mode %q", f.Mode)
	}
	if f.Backend != "" && f.Backend != snapshotmount.BackendFUSE && f.Backend != snapshotmount.BackendNFS {
		return f, fmt.Errorf("invalid backend %q", f.Backend)
	}
	if f.Outpost != "" {
		if !outpost.IsValidName(f.Outpost) {
			return f, fmt.Errorf("invalid outpost %q", f.Outpost)
		}
		if f.MountPath != "" {
			return f, fmt.Errorf("mount-path cannot be combined with an outpost")
		}
	}
	if f.ShareName != "" {
		if f.Outpost == "" {
			return f, fmt.Errorf("share-name requires an outpost")
		}
		if err := outpost.ValidateShareName(f.ShareName); err != nil {
			return f, err
		}
	}
	if err := snapshotmount.ValidateMountPath(f.MountPath); err != nil {
		return f, err
	}
	return f, nil
}

func (f mountForm) hasBackupParams() bool {
	return f.BackupType != "" && f.BackupID != "" && f.BackupTime != "" && f.FileName != ""
}

func (f mountForm) safeTime() (string, error) {
	parsedTime, err := time.Parse(time.RFC3339, f.BackupTime)
	if err != nil {
		return "", err
	}
	return snapshotmount.DirTime(parsedTime), nil
}

func activeWorkflowUPID(ctx context.Context, app *application.Runtime, kind, key string) (string, bool) {
	execution, err := app.Engine.ActiveExecution(ctx, kind, key)
	if err != nil {
		return "", false
	}
	var input struct {
		UPID string `json:"upid"`
	}
	if err := json.Unmarshal(execution.Payload, &input); err != nil || input.UPID == "" {
		return "", false
	}
	return input.UPID, true
}

func newTask(workerType, datastore, key string) (*tasklog.WorkerTask, error) {
	wid := tasklog.FormatWorkerID(datastore, workerType+"-", key)
	task, err := tasklog.NewWorkerTask("pbsplus", workerType, wid)
	if err == nil {
		task.LogString("queued " + workerType + " workflow")
	}
	return task, err
}

func submitSnapshotWorkflow(w http.ResponseWriter, r *http.Request, app *application.Runtime, kind, key, lockKey string, payload any, timeout time.Duration) (string, bool) {
	request, err := jobs.NewWorkflowSubmit(kind, key, "manual", "", payload, []string{lockKey}, 1, timeout)
	if err != nil {
		respond.WriteErrorResponse(w, err)
		return "", false
	}
	blocker, blocked := activeWorkflowUPID(r.Context(), app, kind, key)
	execution, _, err := app.Engine.Submit(r.Context(), request)
	if err != nil {
		respond.WriteErrorResponse(w, err)
		return "", false
	}
	upid := ""
	var input struct {
		UPID string `json:"upid"`
	}
	if err := json.Unmarshal(execution.Payload, &input); err == nil {
		upid = input.UPID
	}
	if task, ok := tasklog.LookupTask(upid); ok {
		app.Engine.BindTaskAbort(execution.ID, task)
		if blocked {
			task.LogString("waiting for " + kind + " task " + blocker + " to finish")
		}
	}
	return upid, true
}

const (
	snapshotMountLockPrefix   = "snapshot-mount:"
	snapshotComposeLockPrefix = "snapshot-compose:"
	snapshotLongTaskTimeout   = 10 * time.Minute
)

type snapshotTaskSpec struct {
	workerType string
	datastore  string
	workflow   string
	key        string
	lockPrefix string
	timeout    time.Duration
	buildInput func(upid string) any
}

func runSnapshotTask(w http.ResponseWriter, r *http.Request, app *application.Runtime, spec snapshotTaskSpec) {
	task, err := newTask(spec.workerType, spec.datastore, spec.key)
	if err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}
	upid, ok := submitSnapshotWorkflow(w, r, app, spec.workflow, spec.key, spec.lockPrefix+spec.key, spec.buildInput(upidTask(task)), spec.timeout)
	if !ok {
		task.CloseErr(fmt.Errorf("workflow submit failed"))
		return
	}
	writeRunResponse(w, upid)
}

func ExtJsMountHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		if err := r.ParseForm(); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		f, err := parseMountForm(r)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		safeTime, err := f.safeTime()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		if !f.hasBackupParams() {
			respond.BadRequest(w, "missing backup parameters")
			return
		}
		key := snapshotmount.Key(f.Datastore, f.Namespace, f.BackupType, f.BackupID, safeTime)
		runSnapshotTask(w, r, app, snapshotTaskSpec{
			workerType: "mount",
			datastore:  f.Datastore,
			workflow:   jobs.WorkflowSnapshotMount,
			key:        key,
			lockPrefix: snapshotMountLockPrefix,
			timeout:    time.Minute,
			buildInput: func(upid string) any {
				return jobs.SnapshotMountInput{
					Datastore:  f.Datastore,
					Namespace:  f.Namespace,
					BackupType: f.BackupType,
					BackupID:   f.BackupID,
					BackupTime: f.BackupTime,
					FileName:   f.FileName,
					Mode:       f.Mode,
					Backend:    f.Backend,
					Outpost:    f.Outpost,
					ShareName:  f.ShareName,
					MountPath:  f.MountPath,
					UPID:       upid,
					Web:        true,
				}
			},
		})
	}
}

func upidTask(task *tasklog.WorkerTask) string {
	if task == nil {
		return ""
	}
	return task.UPID()
}

func ExtJsInitHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		if err := r.ParseForm(); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		datastore := validate.DecodePath(r.PathValue("datastore"))
		if datastore == "" {
			respond.BadRequest(w, "missing datastore")
			return
		}
		in := jobs.SnapshotInitInput{
			Datastore:  datastore,
			Namespace:  strings.TrimSpace(r.FormValue("ns")),
			BackupType: strings.TrimSpace(r.FormValue("backup-type")),
			BackupID:   strings.TrimSpace(r.FormValue("backup-id")),
			Backend:    strings.TrimSpace(r.FormValue("backend")),
			Outpost:    strings.TrimSpace(r.FormValue("outpost")),
			MountPath:  strings.TrimSpace(r.FormValue("mount-path")),
			Web:        true,
		}
		if in.BackupType == "" || in.BackupID == "" {
			respond.BadRequest(w, "missing backup parameters")
			return
		}

		key := snapshotmount.Key(in.Datastore, in.Namespace, in.BackupType, in.BackupID, "init")
		runSnapshotTask(w, r, app, snapshotTaskSpec{
			workerType: "init",
			datastore:  in.Datastore,
			workflow:   jobs.WorkflowSnapshotInit,
			key:        key,
			lockPrefix: snapshotMountLockPrefix,
			timeout:    time.Minute,
			buildInput: func(upid string) any {
				in.UPID = upid
				return in
			},
		})
	}
}

func ExtJsUnmountHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		if err := r.ParseForm(); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		f, err := parseMountForm(r)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		key := ""
		if f.MountPath != "" {
			session, found, err := snapshotmount.FindSessionByMountPoint(f.MountPath)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			if found {
				key = session.ServiceKey
			}
		} else {
			if !f.hasBackupParams() {
				respond.BadRequest(w, "missing backup parameters or mount-path")
				return
			}
			safeTime, err := f.safeTime()
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			key = snapshotmount.Key(f.Datastore, f.Namespace, f.BackupType, f.BackupID, safeTime)
		}

		runSnapshotTask(w, r, app, snapshotTaskSpec{
			workerType: "unmount",
			datastore:  f.Datastore,
			workflow:   jobs.WorkflowSnapshotUnmount,
			key:        key,
			lockPrefix: snapshotMountLockPrefix,
			timeout:    time.Minute,
			buildInput: func(upid string) any {
				return jobs.SnapshotUnmountInput{
					Datastore:  f.Datastore,
					Namespace:  f.Namespace,
					BackupType: f.BackupType,
					BackupID:   f.BackupID,
					BackupTime: f.BackupTime,
					FileName:   f.FileName,
					MountPath:  f.MountPath,
					Force:      f.Force,
					UPID:       upid,
					Web:        true,
				}
			},
		})
	}
}

func ExtJsCommitHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		if err := r.ParseForm(); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		f, err := parseMountForm(r)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		if f.MountPath == "" && !f.hasBackupParams() {
			respond.BadRequest(w, "missing mount-path parameter")
			return
		}
		var session snapshotmount.Session
		if f.MountPath != "" {
			loaded, found, ferr := snapshotmount.FindSessionByMountPoint(f.MountPath)
			if ferr != nil {
				respond.WriteErrorResponse(w, ferr)
				return
			}
			if !found {
				respond.WriteErrorResponse(w, fmt.Errorf("no mount session at %s", f.MountPath))
				return
			}
			session = loaded
		} else {
			safe, serr := f.safeTime()
			if serr != nil {
				respond.WriteErrorResponse(w, serr)
				return
			}
			loaded, lerr := snapshotmount.LoadSession(snapshotmount.Key(f.Datastore, f.Namespace, f.BackupType, f.BackupID, safe))
			if lerr != nil {
				respond.WriteErrorResponse(w, lerr)
				return
			}
			session = loaded
		}
		if !session.CommitCapable() {
			respond.WriteErrorResponse(w, fmt.Errorf("mount at %s is not commit-capable (read-only or offline)", f.MountPath))
			return
		}
		key := session.ServiceKey
		runSnapshotTask(w, r, app, snapshotTaskSpec{
			workerType: "commit",
			datastore:  session.Datastore,
			workflow:   jobs.WorkflowSnapshotCommit,
			key:        key,
			lockPrefix: snapshotMountLockPrefix,
			timeout:    snapshotLongTaskTimeout,
			buildInput: func(upid string) any {
				return jobs.SnapshotCommitInput{
					Datastore:  session.Datastore,
					Namespace:  session.Namespace,
					BackupType: session.BackupType,
					BackupID:   session.BackupID,
					BackupTime: session.BackupTime,
					MountPath:  session.MountPoint,
					UPID:       upid,
					Web:        true,
				}
			},
		})
	}
}

func ExtJsMountsHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		sessions, err := snapshotmount.ListSessions()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		datastore := validate.DecodePath(r.PathValue("datastore"))
		type sessionView struct {
			Datastore     string `json:"datastore"`
			Namespace     string `json:"namespace"`
			BackupType    string `json:"backup-type"`
			BackupID      string `json:"backup-id"`
			BackupTime    string `json:"backup-time"`
			FileName      string `json:"file-name"`
			Mode          string `json:"mode"`
			Backend       string `json:"backend"`
			Outpost       string `json:"outpost"`
			ShareName     string `json:"share-name"`
			Profile       string `json:"profile"`
			Endpoint      string `json:"endpoint"`
			MountPoint    string `json:"mount-point"`
			Mounted       bool   `json:"mounted"`
			CommitCapable bool   `json:"commit-capable"`
		}
		views := make([]sessionView, 0, len(sessions))
		for _, s := range sessions {
			if datastore != "" && s.Datastore != datastore {
				continue
			}
			mounted := snapshotmount.IsMounted(s.MountPoint)
			if s.Outpost != "" {
				mounted = outpost.EndpointOf(s.Outpost, snapshotmount.ShareName(s)) != ""
			}
			views = append(views, sessionView{
				Datastore:     s.Datastore,
				Namespace:     s.Namespace,
				BackupType:    s.BackupType,
				BackupID:      s.BackupID,
				BackupTime:    s.BackupTime,
				FileName:      s.FileName,
				Mode:          s.Mode,
				Backend:       s.Backend,
				Outpost:       s.Outpost,
				ShareName:     snapshotmount.ShareName(s),
				Profile:       s.Profile,
				Endpoint:      s.Endpoint,
				MountPoint:    s.MountPoint,
				Mounted:       mounted,
				CommitCapable: s.CommitCapable(),
			})
		}
		sort.Slice(views, func(i, j int) bool {
			if views[i].Datastore != views[j].Datastore {
				return views[i].Datastore < views[j].Datastore
			}
			return views[i].MountPoint < views[j].MountPoint
		})
		writeExtJS(w, views)
	}
}

func ExtJsUnmountAllHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		if err := r.ParseForm(); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		datastore := validate.DecodePath(r.PathValue("datastore"))
		ns := strings.TrimSpace(r.FormValue("ns"))
		if err := validate.ValidateDatastore(datastore); err != nil {
			respond.WriteErrorResponse(w, fmt.Errorf("invalid datastore: %w", err))
			return
		}
		if err := validate.ValidateNamespace(ns); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		ctx := context.WithoutCancel(r.Context())
		sessions, err := snapshotmount.ListSessions()
		if err != nil {
			log.Error(err, "")
		}
		for _, s := range sessions {
			if s.Datastore != datastore || (ns != "" && !strings.HasPrefix(s.Namespace, ns)) {
				continue
			}
			if s.Outpost != "" && s.ShareName != "" {
				outpost.Detach(s.Outpost, s.ShareName)
			}
			sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			if err := systemd.StopMountService(sctx, s.ServiceName()); err != nil {
				log.Error(err, "")
			}
			cancel()
			if snapshotmount.IsMounted(s.MountPoint) {
				if err := snapshotmount.UnmountPath(ctx, s.MountPoint); err != nil {
					log.Error(err, "")
					continue
				}
			}
			if s.OverlayDir != "" {
				if err := os.RemoveAll(s.OverlayDir); err != nil {
					log.Error(err, "")
				}
			}
			if s.SocketPath != "" {
				for _, suffix := range []string{"", ".monitor", ".log"} {
					if err := os.Remove(s.SocketPath + suffix); err != nil && !os.IsNotExist(err) {
						log.Error(err, "")
					}
				}
			}
			if err := snapshotmount.DeleteSession(s.ServiceKey); err != nil {
				log.Error(err, "")
			}
		}

		base := filepath.Clean(filepath.Join(conf.RestoreMountBasePath, datastore))
		if ns != "" {
			base = filepath.Join(base, ns)
		}
		if err := validate.SanitizeMountPoint(base, conf.RestoreMountBasePath); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		services, err := systemd.ListMountServices(sctx)
		cancel()
		if err != nil {
			log.Error(fmt.Errorf("list services: %w", err), "")
		}
		prefix := "pbs-plus-snapshot-mount-"
		for _, svc := range services {
			if strings.HasPrefix(svc, prefix) {
				sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
				if err := systemd.StopMountService(sctx, svc); err != nil {
					log.Error(err, "")
				}
				cancel()
			}
		}

		allMPs, err := snapshotmount.ParseMountPoints()
		if err != nil {
			respond.WriteErrorResponse(w, fmt.Errorf("read mounts: %w", err))
			return
		}
		var targets []string
		for _, mp := range allMPs {
			clean := filepath.Clean(mp)
			if clean == base || validate.IsPathWithin(base, clean) {
				targets = append(targets, clean)
			}
		}
		sort.Slice(targets, func(i, j int) bool {
			di := strings.Count(targets[i], string(filepath.Separator))
			dj := strings.Count(targets[j], string(filepath.Separator))
			if di == dj {
				return len(targets[i]) > len(targets[j])
			}
			return di > dj
		})
		for _, mp := range targets {
			if snapshotmount.IsMounted(mp) {
				if err := snapshotmount.UnmountPath(ctx, mp); err != nil {
					log.Error(err, "")
				}
			}
		}

		if err := snapshotmount.RemoveUnmounted(base); err != nil && !os.IsNotExist(err) {
			log.Error(err, "")
		}

		writeJSON(w, backupapi.BackupRunResponse{
			Success: true,
			Status:  http.StatusOK,
			Message: "unmounted all within datastore",
		})
	}
}

func writeRunResponse(w http.ResponseWriter, upid string) {
	w.Header().Set("Content-Type", "application/json")
	response := struct {
		Success bool   `json:"success"`
		Status  int    `json:"status"`
		Data    string `json:"data"`
	}{Success: true, Status: http.StatusOK, Data: upid}
	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Error(err, "")
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Error(err, "")
	}
}

func writeExtJS(w http.ResponseWriter, data any) {
	writeJSON(w, struct {
		Status  int  `json:"status"`
		Success bool `json:"success"`
		Data    any  `json:"data"`
	}{Status: http.StatusOK, Success: true, Data: data})
}
