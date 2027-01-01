//go:build linux

package notification

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"uuid"
)

const (
	// every 5 seconds and routes them through matchers/endpoints.
	SpoolDir = conf.DbBasePath + "/notifications"

	DefaultMode = "notification-system"

	// Our custom templates must be installed here (or in the override dir).
	VendorTemplateDir = "/usr/share/proxmox-backup/templates/default"

	// OverrideTemplateDir is where user-provided template overrides live.
	OverrideTemplateDir = "/etc/proxmox-backup/notification-templates/default"
)

type NotificationMode string

const (
	ModeNotificationSystem NotificationMode = "notification-system"
	ModeLegacySendmail     NotificationMode = "legacy-sendmail"
)

type JobType string

const (
	JobTypeBackup       JobType = "backup"
	JobTypeRestore      JobType = "restore"
	JobTypeVerification JobType = "verification"
)

// This struct mirrors proxmox_notify::Notification from the proxmox-notify crate.
// All JSON field names use kebab-case to match the Rust serde rename_all = "kebab-case".
type notification struct {
	// Content is the externally-tagged enum: {"template": {"template-name": "...", "data": {...}}}
	Content  json.RawMessage `json:"content"`
	Metadata metadata        `json:"metadata"`
	ID       string          `json:"id"`
}

type templateContent struct {
	TemplateName string          `json:"template-name"`
	Data         json.RawMessage `json:"data"`
}

type metadata struct {
	Severity         string            `json:"severity"`
	Timestamp        int64             `json:"timestamp"`
	AdditionalFields map[string]string `json:"additional-fields"`
}

// like "d2d-backup", "d2d-restore", "d2d-verify"  -  these appear in the
// PBS matcher UI dropdown alongside the built-in types (gc, sync, verify, etc.).
// For ModeLegacySendmail, it invokes /usr/sbin/sendmail directly.
func Send(mode string, jobType JobType, jobID, datastore string, jobErr error, details map[string]string) {
	nm := NotificationMode(mode)
	if nm == "" {
		nm = ModeNotificationSystem
	}

	severity := "info"
	if jobErr != nil {
		severity = "error"
	}
	if severity == "info" && details != nil {
		if warningsStr, ok := details["warnings"]; ok {
			if n, err := strconv.Atoi(warningsStr); err != nil {
				log.Error(err, "")
			} else if n > 0 {
				severity = "notice"
			}
		}
	}

	ts := time.Now()

	fields := map[string]string{
		"hostname":  getHostname(),
		"type":      "d2d-" + string(jobType),
		"job-id":    jobID,
		"datastore": datastore,
	}
	maps.Copy(fields, details)

	templateName := fmt.Sprintf("d2d-%s-ok", jobType)
	title := fmt.Sprintf("D2D %s job '%s' completed successfully", jobType, jobID)
	if jobErr != nil {
		templateName = fmt.Sprintf("d2d-%s-err", jobType)
		title = fmt.Sprintf("D2D %s job '%s' failed", jobType, jobID)
	}

	tmplData := map[string]any{
		"timestamp": ts.Format(time.RFC3339),
		"title":     title,
		"job-id":    jobID,
		"datastore": datastore,
		"job-type":  string(jobType),
		"error":     errStr(jobErr),
	}
	for k, v := range details {
		if _, exists := tmplData[k]; !exists {
			tmplData[k] = v
		}
	}
	n, err := buildTemplateNotification(templateName, tmplData, severity, ts.Unix(), fields)
	if err != nil {
		log.Error(err, "failed to build template notification")
		return
	}

	switch nm {
	case ModeLegacySendmail:
		sendLegacy(n, title)
	default:
		sendViaSpool(n)
	}
}

func buildTemplateNotification(templateName string, tmplData any, severity string, timestamp int64, fields map[string]string) (notification, error) {
	tmplJSON, err := json.Marshal(tmplData)
	if err != nil {
		return notification{}, fmt.Errorf("marshal template data: %w", err)
	}

	tcJSON, err := json.Marshal(templateContent{
		TemplateName: templateName,
		Data:         tmplJSON,
	})
	if err != nil {
		return notification{}, fmt.Errorf("marshal template content: %w", err)
	}

	wrappedContent, err := json.Marshal(map[string]json.RawMessage{
		"template": tcJSON,
	})
	if err != nil {
		return notification{}, fmt.Errorf("wrap template content: %w", err)
	}

	return notification{
		Content: wrappedContent,
		Metadata: metadata{
			Severity:         severity,
			Timestamp:        timestamp,
			AdditionalFields: fields,
		},
		ID: uuid.New().String(),
	}, nil
}

// /var/lib/proxmox-backup/notifications/ every 5 seconds and calls
func sendViaSpool(n notification) {
	n.Metadata.Severity = normalizeSeverity(n.Metadata.Severity)

	if err := os.MkdirAll(SpoolDir, 0770); err != nil {
		log.Error(err, "failed to create notification spool dir")
		logFallback(n)
		return
	}

	data, err := json.Marshal(n)
	if err != nil {
		log.Error(err, "failed to marshal notification")
		logFallback(n)
		return
	}

	path := filepath.Join(SpoolDir, n.ID+".json")
	if err := writeSpoolFile(path, data); err != nil {
		log.Error(err, "failed to write notification spool file", "path", path)
		logFallback(n)
		return
	}

	slog.Info("queued notification via PBS spool", "id", n.ID, "severity", n.Metadata.Severity)
}

func writeSpoolFile(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		if tmpName != "" {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0660); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	tmpName = ""
	return nil
}

// An unknown severity fails proxmox_notify's deserialization, which wedges the
// PBS spool worker on that file forever; clamp instead of poisoning the queue.
func normalizeSeverity(severity string) string {
	switch severity {
	case "info", "notice", "warning", "error", "unknown":
		return severity
	default:
		log.Error(fmt.Errorf("unknown notification severity %q, falling back to info", severity), "")
		return "info"
	}
}

// sendLegacy sends a notification directly via sendmail.
// This matches PBS's send_sendmail_legacy_notification behavior:
func sendLegacy(n notification, subject string) {
	body := formatBody(n)

	cmd := exec.CommandContext(context.Background(), "sendmail", "-t", "-oi")
	cmd.Stdin = strings.NewReader(fmt.Sprintf(
		"From: root@%s\nTo: root@pam\nSubject: %s\nContent-Type: text/plain; charset=UTF-8\n\n%s\n",
		getHostname(), subject, body,
	))

	if output, err := cmd.CombinedOutput(); err != nil {
		log.Error(err,

			"failed to send legacy sendmail notification", "output", string(output))

		return
	}

	slog.Info("sent legacy sendmail notification", "id", n.ID)
}

func formatBody(n notification) string {
	var sb strings.Builder
	fields := n.Metadata.AdditionalFields

	sb.WriteString("PBS Plus D2D Notification\n\n")
	fmt.Fprintf(&sb, "Job Type: %s\n", fields["type"])
	fmt.Fprintf(&sb, "Job ID: %s\n", fields["job-id"])
	fmt.Fprintf(&sb, "Datastore: %s\n", fields["datastore"])
	fmt.Fprintf(&sb, "Severity: %s\n", n.Metadata.Severity)
	fmt.Fprintf(&sb, "Host: %s\n", fields["hostname"])
	fmt.Fprintf(&sb, "Time: %s\n", time.Unix(n.Metadata.Timestamp, 0).Format(time.RFC3339))

	if errMsg := fields["error"]; errMsg != "" {
		fmt.Fprintf(&sb, "\nError: %s\n", errMsg)
	}

	return sb.String()
}

func errStr(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func getHostname() string {
	if host, err := os.Hostname(); err == nil && strings.TrimSpace(host) != "" {
		return strings.TrimSpace(host)
	}
	return "localhost"
}

func logFallback(n notification) {
	title := n.Metadata.AdditionalFields["title"]
	if title == "" {
		title = fmt.Sprintf("notification %s", n.ID)
	}
	slog.Info("pBS Plus notification (spool unavailable)",
		"title", title, "severity", n.Metadata.Severity)
}
