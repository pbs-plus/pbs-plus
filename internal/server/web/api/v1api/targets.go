//go:build linux

package v1api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

type TargetView struct {
	Name             string `json:"name"`
	Type             string `json:"type"`
	Access           string `json:"access,omitempty"`
	Path             string `json:"path,omitempty"`
	AgentHost        string `json:"agent_host,omitempty"`
	OS               string `json:"os,omitempty"`
	VolumeID         string `json:"volume_id,omitempty"`
	VolumeType       string `json:"volume_type,omitempty"`
	VolumeFS         string `json:"volume_fs,omitempty"`
	VolumeTotalBytes int    `json:"volume_total_bytes,omitempty"`
	VolumeUsedBytes  int    `json:"volume_used_bytes,omitempty"`
	VolumeFreeBytes  int    `json:"volume_free_bytes,omitempty"`
	ConnectionStatus bool   `json:"connection_status"`
	DatabaseHost     string `json:"database_host,omitempty"`
	DatabasePort     int    `json:"database_port,omitempty"`
	DatabaseVariant  string `json:"database_variant,omitempty"`
	LastChecked      string `json:"last_checked,omitempty"`
}

func targetToView(t coredb.Target, entry *application.StatusEntry) TargetView {
	connStatus := t.ConnectionStatus
	totalBytes := t.VolumeTotalBytes
	usedBytes := t.VolumeUsedBytes
	freeBytes := t.VolumeFreeBytes
	lastChecked := ""
	if entry != nil {
		if entry.ConnectionStatus != nil {
			connStatus = *entry.ConnectionStatus
		}
		if entry.VolumeTotalBytes > 0 {
			totalBytes = entry.VolumeTotalBytes
		}
		if entry.VolumeUsedBytes > 0 {
			usedBytes = entry.VolumeUsedBytes
		}
		if entry.VolumeFreeBytes > 0 {
			freeBytes = entry.VolumeFreeBytes
		}
		if !entry.CheckedAt.IsZero() {
			lastChecked = entry.CheckedAt.UTC().Format(time.RFC3339)
		}
	}

	return TargetView{
		Name:             t.Name,
		Type:             string(t.Type),
		Access:           string(t.Access),
		Path:             t.Path,
		AgentHost:        t.AgentHost.Name,
		OS:               t.AgentHost.OperatingSystem,
		VolumeID:         t.VolumeID,
		VolumeType:       t.VolumeType,
		VolumeFS:         t.VolumeFS,
		VolumeTotalBytes: totalBytes,
		VolumeUsedBytes:  usedBytes,
		VolumeFreeBytes:  freeBytes,
		ConnectionStatus: connStatus,
		DatabaseHost:     t.DatabaseHost,
		DatabasePort:     t.DatabasePort,
		DatabaseVariant:  t.DatabaseVariant,
		LastChecked:      lastChecked,
	}
}

// TargetsHandler serves GET /api/v1/targets.
func (a *API) TargetsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}
		if !caller.CanReadTargets() {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to inspect targets"))
			return
		}

		live, err := parseBoolQuery(r, "live")
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		targets, err := a.app.Target.GetAllTargets()
		if err != nil {
			writeDomainError(w, err)
			return
		}

		q := r.URL.Query()
		filterType := strings.TrimSpace(q.Get("type"))
		filterAgentHost := strings.TrimSpace(q.Get("agent_host"))
		filterStatus := strings.TrimSpace(q.Get("status"))

		filtered := make([]coredb.Target, 0, len(targets))
		for _, t := range targets {
			if filterType != "" && !strings.EqualFold(string(t.Type), filterType) {
				continue
			}
			if filterAgentHost != "" && t.AgentHost.Name != filterAgentHost {
				continue
			}
			filtered = append(filtered, t)
		}

		if live && len(filtered) > 0 {
			checkCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
			_ = a.app.Target.CheckStatus(checkCtx, filtered, true, 10*time.Second, 20)
			cancel()
		}

		a.app.Target.OverlayStatus(r.Context(), filtered)
		entries := a.app.Target.GetStatusEntries(r.Context(), filtered)

		out := make([]TargetView, 0, len(filtered))
		for _, t := range filtered {
			var entryPtr *application.StatusEntry
			if e, ok := entries[t.Name]; ok {
				entryPtr = &e
			}
			view := targetToView(t, entryPtr)
			if filterStatus != "" {
				switch strings.ToLower(filterStatus) {
				case "online", "true", "connected":
					if !view.ConnectionStatus {
						continue
					}
				case "offline", "false", "disconnected":
					if view.ConnectionStatus {
						continue
					}
				}
			}
			out = append(out, view)
		}
		writeJSON(w, http.StatusOK, out)
	}
}

// TargetSingleHandler serves GET /api/v1/targets/{name...}.
func (a *API) TargetSingleHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}
		if !caller.CanReadTargets() {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to inspect target"))
			return
		}

		live, err := parseBoolQuery(r, "live")
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		name := strings.TrimSpace(r.PathValue("name"))
		if name == "" {
			respond.BadRequest(w, "target name is required")
			return
		}

		target, err := a.app.Target.GetTarget(name)
		if err != nil {
			writeDomainError(w, err)
			return
		}

		slice := []coredb.Target{target}
		if live {
			checkCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
			_ = a.app.Target.CheckStatus(checkCtx, slice, true, 10*time.Second, 1)
			cancel()
		}
		a.app.Target.OverlayStatus(r.Context(), slice)
		entries := a.app.Target.GetStatusEntries(r.Context(), slice)
		var entryPtr *application.StatusEntry
		if e, ok := entries[target.Name]; ok {
			entryPtr = &e
		}

		writeJSON(w, http.StatusOK, targetToView(slice[0], entryPtr))
	}
}
