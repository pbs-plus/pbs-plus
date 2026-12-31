//go:build linux

package mountapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/snapshotmount"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

type profileView struct {
	ID        string                    `json:"id"`
	Datastore string                    `json:"datastore"`
	Namespace string                    `json:"namespace"`
	Mode      string                    `json:"mode"`
	Outpost   string                    `json:"outpost"`
	ShareName string                    `json:"share-name"`
	MountPath string                    `json:"mount-path"`
	Schedule  string                    `json:"schedule"`
	AutoMount bool                      `json:"auto-mount"`
	Replace   bool                      `json:"replace"`
	Layout    *snapshotmount.PathLayout `json:"layout,omitempty"`
}

func toProfileView(p snapshotmount.Profile) profileView {
	return profileView{
		ID:        p.ID(),
		Datastore: p.Datastore,
		Namespace: p.Namespace,
		Mode:      p.Mode,
		Outpost:   p.Outpost,
		ShareName: p.ShareName,
		MountPath: p.MountPath,
		Schedule:  p.Schedule,
		AutoMount: p.AutoMount,
		Replace:   p.Replace,
		Layout:    p.Layout,
	}
}

func profileFormValues(r *http.Request) snapshotmount.Profile {
	mode := strings.TrimSpace(r.FormValue("mode"))
	if mode == "" {
		mode = snapshotmount.ModeRO
	}
	return snapshotmount.Profile{
		Datastore: strings.TrimSpace(r.FormValue("datastore")),
		Namespace: strings.TrimSpace(r.FormValue("ns")),
		Mode:      mode,
		Outpost:   strings.TrimSpace(r.FormValue("outpost")),
		ShareName: strings.TrimSpace(r.FormValue("share-name")),
		MountPath: strings.TrimSpace(r.FormValue("mount-path")),
		Schedule:  strings.TrimSpace(r.FormValue("schedule")),
		AutoMount: r.FormValue("auto-mount") == "1" || r.FormValue("auto-mount") == "true",
		Replace:   r.FormValue("replace") == "1" || r.FormValue("replace") == "true",
	}
}

func readProfileLayout(r *http.Request, p *snapshotmount.Profile) error {
	raw := r.FormValue("layout")
	if raw == "" {
		return nil
	}
	if len(raw) > 8192 || json.Unmarshal([]byte(raw), &p.Layout) != nil {
		return errors.New("invalid layout configuration")
	}
	return nil
}

func ExtJsMountProfilePreviewHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 16384)
		if err := r.ParseForm(); err != nil {
			writeProfileInvalid(w, errors.New("invalid preview form"))
			return
		}
		p := profileFormValues(r)
		if err := readProfileLayout(r, &p); err != nil {
			writeProfileInvalid(w, err)
			return
		}
		plans, err := snapshotmount.PlanProfile(r.Context(), p)
		if err != nil {
			writeProfileInvalid(w, err)
			return
		}
		writeExtJS(w, plans)
	}
}

func writeProfileInvalid(w http.ResponseWriter, err error) {
	respond.Error(w, http.StatusBadRequest, err)
}

func ExtJsMountProfilesHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		if r.Method == http.MethodGet {
			profiles, err := snapshotmount.ListProfiles()
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			views := make([]profileView, 0, len(profiles))
			for _, p := range profiles {
				views = append(views, toProfileView(p))
			}
			writeExtJS(w, views)
			return
		}
		if err := r.ParseForm(); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		p := profileFormValues(r)
		if err := readProfileLayout(r, &p); err != nil {
			writeProfileInvalid(w, err)
			return
		}
		if err := snapshotmount.ValidateProfile(p); err != nil {
			writeProfileInvalid(w, err)
			return
		}
		if _, exists, err := snapshotmount.LoadProfile(p.ID()); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		} else if exists {
			respond.WriteErrorResponse(w, fmt.Errorf("batch profile for %s already exists", p.ID()))
			return
		}
		p.CreatedAt = time.Now().Unix()
		p.UpdatedAt = p.CreatedAt
		if err := snapshotmount.SaveProfile(p); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		writeExtJS(w, toProfileView(p))
	}
}

func ExtJsMountProfileSingleHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut && r.Method != http.MethodDelete && r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		id := r.PathValue("id")
		existing, ok, err := snapshotmount.LoadProfile(id)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		if !ok {
			respond.NotFound(w, "no such profile")
			return
		}
		switch r.Method {
		case http.MethodGet:
			writeExtJS(w, toProfileView(existing))
		case http.MethodPut:
			if err := r.ParseForm(); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			p := profileFormValues(r)
			if err := readProfileLayout(r, &p); err != nil {
				writeProfileInvalid(w, err)
				return
			}
			if _, ok := r.Form["layout"]; !ok {
				p.Layout = existing.Layout
			}
			if _, ok := r.Form["datastore"]; !ok {
				p.Datastore = existing.Datastore
				p.Namespace = existing.Namespace
			}
			if _, ok := r.Form["outpost"]; !ok {
				p.Outpost = existing.Outpost
			}
			if _, ok := r.Form["share-name"]; !ok {
				p.ShareName = existing.ShareName
			}
			if _, ok := r.Form["mount-path"]; !ok {
				p.MountPath = existing.MountPath
			}
			if err := snapshotmount.ValidateProfile(p); err != nil {
				writeProfileInvalid(w, err)
				return
			}
			p.CreatedAt = existing.CreatedAt
			p.UpdatedAt = time.Now().Unix()
			if err := snapshotmount.SaveProfile(p); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			writeExtJS(w, toProfileView(p))
		case http.MethodDelete:
			if err := snapshotmount.DeleteProfile(id); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			writeExtJS(w, toProfileView(existing))
		}
	}
}

func ExtJsMountProfileMountHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		id := r.PathValue("id")
		p, ok, err := snapshotmount.LoadProfile(id)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		if !ok {
			respond.NotFound(w, "no such profile")
			return
		}
		task, err := newTask("mount", p.Datastore, id)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		go func(ctx context.Context) {
			if err := snapshotmount.ReconcileProfileNow(ctx, app.Engine, p); err != nil {
				task.CloseErr(err)
				return
			}
			task.LogString("reconciled batch profile " + id)
			task.CloseOK()
		}(context.WithoutCancel(r.Context()))
		writeExtJS(w, upidTask(task))
	}
}
