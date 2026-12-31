package operator

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/database"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

const (
	DBEnginePostgreSQL = "postgresql"
	DBEngineMySQL      = "mysql"
	DBEngineMariaDB    = "mariadb"

	defaultDBTimeoutSeconds = int64(4 * 3600)
)

// DatabaseBackupTargetGVR identifies the pbs-plus.io/v1alpha1 DatabaseBackupTarget CRD.
var DatabaseBackupTargetGVR = schema.GroupVersionResource{
	Group:    "pbs-plus.io",
	Version:  "v1alpha1",
	Resource: "databasebackuptargets",
}

// DatabaseTargetInfo holds the parsed and validated spec of a DatabaseBackupTarget CR.
type DatabaseTargetInfo struct {
	Namespace                string
	Name                     string
	Generation               int64
	Engine                   string
	Host                     string
	Port                     int
	TLSMode                  string
	CASecretName             string
	CASecretKey              string
	SecretName               string
	Username                 string
	UsernameKey              string
	PasswordKey              string
	Scope                    string
	Database                 string
	TimeoutSeconds           int64
	AllowRestoreToNamespaces []string
	ClientImage              string
	ClientDir                string
	VersionPolicy            string
	StagingSizeLimit         string
	StagingStorageClass      string
	StagingSize              string
	ServiceAccountName       string
	PodLabels                map[string]string
	RunAsUser                *int64
	FSGroup                  *int64
	Resources                *corev1.ResourceRequirements
	RestoreEnabled           bool
	RestoreSecretName        string
	RestoreUsername          string
	RestoreUsernameKey       string
	RestorePasswordKey       string
	RestoreTimeoutSeconds    int64
	ValidationErr            string
}

// EffectiveRestoreCredentials returns the Secret name, optional literal username,
// and Secret keys to use when restoring into this database target.
func (d DatabaseTargetInfo) EffectiveRestoreCredentials() (secretName, username, usernameKey, passwordKey string) {
	if d.RestoreSecretName != "" {
		return d.RestoreSecretName, d.RestoreUsername, d.RestoreUsernameKey, d.RestorePasswordKey
	}
	return d.SecretName, d.Username, d.UsernameKey, d.PasswordKey
}

// Key returns the PBS Plus VolumeID / drive identifier for this database target.
func (d DatabaseTargetInfo) Key() string {
	return "db/" + d.Namespace + "/" + d.Name
}

// DatabaseEngine returns the internal/database engine identifier ("postgresql" or "mysql").
func (d DatabaseTargetInfo) DatabaseEngine() string {
	if d.Engine == DBEnginePostgreSQL {
		return database.EnginePostgreSQL
	}
	return database.EngineMySQL
}

// ClientFamily returns the internal/database client family ("postgresql", "mysql", or "mariadb").
func (d DatabaseTargetInfo) ClientFamily() string {
	switch d.Engine {
	case DBEnginePostgreSQL:
		return database.FamilyPostgreSQL
	case DBEngineMariaDB:
		return database.FamilyMariaDB
	default:
		return database.FamilyMySQL
	}
}

// ParseDatabaseTarget converts an unstructured DatabaseBackupTarget into a validated DatabaseTargetInfo.
func ParseDatabaseTarget(obj *unstructured.Unstructured) DatabaseTargetInfo {
	info := DatabaseTargetInfo{
		Namespace:  obj.GetNamespace(),
		Name:       obj.GetName(),
		Generation: obj.GetGeneration(),
	}

	var errs []string
	spec, _, _ := unstructured.NestedMap(obj.Object, "spec")

	info.Engine = strings.ToLower(strings.TrimSpace(nestedStr(spec, "engine")))
	switch info.Engine {
	case DBEnginePostgreSQL, DBEngineMySQL, DBEngineMariaDB:
	default:
		errs = append(errs, fmt.Sprintf("unsupported engine %q (expected postgresql, mysql, or mariadb)", info.Engine))
	}

	info.Host = strings.TrimSpace(nestedStr(spec, "connection", "host"))
	if info.Host == "" {
		errs = append(errs, "spec.connection.host is required")
	}

	port, portFound, portErr := unstructured.NestedInt64(spec, "connection", "port")
	switch {
	case portErr != nil:
		errs = append(errs, fmt.Sprintf("invalid spec.connection.port: %v", portErr))
	case portFound && port != 0:
		info.Port = int(port)
	case info.Engine == DBEnginePostgreSQL:
		info.Port = 5432
	default:
		info.Port = 3306
	}
	if info.Port < 1 || info.Port > 65535 {
		errs = append(errs, fmt.Sprintf("spec.connection.port %d must be between 1 and 65535", info.Port))
	}

	info.CASecretName = strings.TrimSpace(nestedStr(spec, "connection", "caSecretRef", "name"))
	info.CASecretKey = strings.TrimSpace(nestedStr(spec, "connection", "caSecretRef", "key"))
	if info.CASecretName != "" && info.CASecretKey == "" {
		info.CASecretKey = "ca.crt"
	}

	info.TLSMode = strings.ToLower(strings.TrimSpace(nestedStr(spec, "connection", "tlsMode")))
	if info.TLSMode == "" {
		switch {
		case info.CASecretName != "":
			switch info.Engine {
			case DBEnginePostgreSQL:
				info.TLSMode = "verify-ca"
			case DBEngineMySQL:
				info.TLSMode = "verify_ca"
			default:
				info.TLSMode = "required"
			}
		case info.Engine == DBEnginePostgreSQL:
			info.TLSMode = "prefer"
		default:
			info.TLSMode = "preferred"
		}
	} else {
		mode, err := normalizeDatabaseTLSMode(info.Engine, info.TLSMode)
		if err != nil {
			errs = append(errs, err.Error())
		} else {
			info.TLSMode = mode
		}
	}

	info.SecretName = strings.TrimSpace(nestedStr(spec, "credentials", "secretName"))
	if info.SecretName == "" {
		errs = append(errs, "spec.credentials.secretName is required")
	}
	info.Username = strings.TrimSpace(nestedStr(spec, "credentials", "username"))
	info.UsernameKey = strings.TrimSpace(nestedStr(spec, "credentials", "usernameKey"))
	if info.Username == "" && info.UsernameKey == "" {
		info.UsernameKey = "username"
	}
	info.PasswordKey = strings.TrimSpace(nestedStr(spec, "credentials", "passwordKey"))
	if info.PasswordKey == "" {
		info.PasswordKey = "password"
	}

	info.Scope = strings.ToLower(strings.TrimSpace(nestedStr(spec, "backup", "scope")))
	if info.Scope == "" {
		info.Scope = "server"
	}
	info.Database = strings.TrimSpace(nestedStr(spec, "backup", "database"))
	switch info.Scope {
	case "server":
	case "database":
		if info.Database == "" {
			errs = append(errs, "spec.backup.database is required when spec.backup.scope is database")
		}
	default:
		errs = append(errs, fmt.Sprintf("spec.backup.scope %q must be server or database", info.Scope))
	}

	timeout, timeoutFound, timeoutErr := unstructured.NestedInt64(spec, "backup", "timeoutSeconds")
	switch {
	case timeoutErr != nil:
		errs = append(errs, fmt.Sprintf("invalid spec.backup.timeoutSeconds: %v", timeoutErr))
	case timeoutFound && timeout > 0:
		info.TimeoutSeconds = timeout
	default:
		info.TimeoutSeconds = defaultDBTimeoutSeconds
	}

	if allowList, allowFound, allowErr := unstructured.NestedStringSlice(spec, "backup", "allowRestoreToNamespaces"); allowErr != nil {
		errs = append(errs, fmt.Sprintf("invalid spec.backup.allowRestoreToNamespaces: %v", allowErr))
	} else if allowFound {
		info.AllowRestoreToNamespaces = parseNamespaceAllowlist(strings.Join(allowList, ","))
	}

	info.ClientImage = strings.TrimSpace(nestedStr(spec, "client", "image"))
	info.ClientDir = strings.TrimSpace(nestedStr(spec, "client", "dir"))
	if info.ClientDir != "" && !filepath.IsAbs(info.ClientDir) {
		errs = append(errs, "spec.client.dir must be an absolute path")
	}

	info.VersionPolicy = strings.TrimSpace(nestedStr(spec, "client", "versionPolicy"))
	if info.VersionPolicy == "" {
		info.VersionPolicy = database.VersionPolicyBestEffort
	}
	if info.VersionPolicy != database.VersionPolicyBestEffort && info.VersionPolicy != database.VersionPolicyStrict {
		errs = append(errs, fmt.Sprintf("spec.client.versionPolicy %q must be bestEffort or strict", info.VersionPolicy))
	}

	info.StagingSizeLimit = strings.TrimSpace(nestedStr(spec, "staging", "sizeLimit"))
	if info.StagingSizeLimit != "" {
		if _, err := resource.ParseQuantity(info.StagingSizeLimit); err != nil {
			errs = append(errs, fmt.Sprintf("invalid spec.staging.sizeLimit %q: %v", info.StagingSizeLimit, err))
		}
	}
	info.StagingStorageClass = strings.TrimSpace(nestedStr(spec, "staging", "storageClassName"))
	info.StagingSize = strings.TrimSpace(nestedStr(spec, "staging", "size"))
	if info.StagingStorageClass != "" {
		if info.StagingSize == "" {
			errs = append(errs, "spec.staging.size is required when spec.staging.storageClassName is set")
		} else if _, err := resource.ParseQuantity(info.StagingSize); err != nil {
			errs = append(errs, fmt.Sprintf("invalid spec.staging.size %q: %v", info.StagingSize, err))
		}
	}

	info.ServiceAccountName = strings.TrimSpace(nestedStr(spec, "worker", "serviceAccountName"))
	if labels, found, _ := unstructured.NestedStringMap(spec, "worker", "podLabels"); found && len(labels) > 0 {
		info.PodLabels = labels
	}
	if uid, found, _ := unstructured.NestedInt64(spec, "worker", "runAsUser"); found && uid > 0 {
		info.RunAsUser = new(uid)
	}
	if fsGroup, found, _ := unstructured.NestedInt64(spec, "worker", "fsGroup"); found && fsGroup > 0 {
		info.FSGroup = new(fsGroup)
	}
	if reqs, err := parseResourceRequirements(spec); err != nil {
		errs = append(errs, err.Error())
	} else {
		info.Resources = reqs
	}

	info.RestoreEnabled = true
	if enabled, found, err := unstructured.NestedBool(spec, "restore", "enabled"); err != nil {
		errs = append(errs, fmt.Sprintf("invalid spec.restore.enabled: %v", err))
	} else if found {
		info.RestoreEnabled = enabled
	}
	info.RestoreSecretName = strings.TrimSpace(nestedStr(spec, "restore", "credentials", "secretName"))
	if info.RestoreSecretName != "" {
		info.RestoreUsername = strings.TrimSpace(nestedStr(spec, "restore", "credentials", "username"))
		info.RestoreUsernameKey = strings.TrimSpace(nestedStr(spec, "restore", "credentials", "usernameKey"))
		if info.RestoreUsername == "" && info.RestoreUsernameKey == "" {
			info.RestoreUsernameKey = "username"
		}
		info.RestorePasswordKey = strings.TrimSpace(nestedStr(spec, "restore", "credentials", "passwordKey"))
		if info.RestorePasswordKey == "" {
			info.RestorePasswordKey = "password"
		}
	}
	rTimeout, rTimeoutFound, rTimeoutErr := unstructured.NestedInt64(spec, "restore", "timeoutSeconds")
	switch {
	case rTimeoutErr != nil:
		errs = append(errs, fmt.Sprintf("invalid spec.restore.timeoutSeconds: %v", rTimeoutErr))
	case rTimeoutFound && rTimeout > 0:
		info.RestoreTimeoutSeconds = rTimeout
	default:
		info.RestoreTimeoutSeconds = info.TimeoutSeconds
	}

	if len(errs) > 0 {
		info.ValidationErr = strings.Join(errs, "; ")
	}
	return info
}

func normalizeDatabaseTLSMode(engine, mode string) (string, error) {
	switch engine {
	case DBEnginePostgreSQL:
		switch mode {
		case "disable", "disabled":
			return "disable", nil
		case "allow":
			return "allow", nil
		case "prefer", "preferred":
			return "prefer", nil
		case "require", "required":
			return "require", nil
		case "verify-ca", "verify_ca":
			return "verify-ca", nil
		case "verify-full", "verify-identity", "verify_identity":
			return "verify-full", nil
		}
	case DBEngineMySQL:
		switch mode {
		case "disable", "disabled":
			return "disabled", nil
		case "prefer", "preferred":
			return "preferred", nil
		case "require", "required":
			return "required", nil
		case "verify-ca", "verify_ca":
			return "verify_ca", nil
		case "verify-full", "verify-identity", "verify_identity":
			return "verify_identity", nil
		}
	case DBEngineMariaDB:
		switch mode {
		case "disable", "disabled":
			return "disabled", nil
		case "prefer", "preferred":
			return "preferred", nil
		case "require", "required":
			return "required", nil
		case "verify-ca", "verify_ca":
			return "verify-ca", nil
		case "verify-full", "verify-identity", "verify_identity":
			return "verify-identity", nil
		}
	default:
		return mode, nil
	}
	return "", fmt.Errorf("unsupported tlsMode %q for engine %s", mode, engine)
}

func parseResourceRequirements(spec map[string]any) (*corev1.ResourceRequirements, error) {
	rawRes, found, err := unstructured.NestedMap(spec, "worker", "resources")
	if err != nil || !found || len(rawRes) == 0 {
		return nil, err
	}
	out := &corev1.ResourceRequirements{}
	for _, section := range []string{"requests", "limits"} {
		m, ok, _ := unstructured.NestedMap(rawRes, section)
		if !ok || len(m) == 0 {
			continue
		}
		list := corev1.ResourceList{}
		for k, v := range m {
			q, err := resource.ParseQuantity(fmt.Sprint(v))
			if err != nil {
				return nil, fmt.Errorf("invalid spec.worker.resources.%s[%s]: %w", section, k, err)
			}
			list[corev1.ResourceName(k)] = q
		}
		if section == "requests" {
			out.Requests = list
		} else {
			out.Limits = list
		}
	}
	if len(out.Requests) == 0 && len(out.Limits) == 0 {
		return nil, nil
	}
	return out, nil
}

func nestedStr(m map[string]any, fields ...string) string {
	val, found, _ := unstructured.NestedString(m, fields...)
	if !found {
		return ""
	}
	return val
}

// DatabaseTargetDrive converts a DatabaseTargetInfo into the PBS Plus DriveInfo representation.
func DatabaseTargetDrive(d DatabaseTargetInfo) fswire.DriveInfo {
	driveType := "Kubernetes MySQL"
	switch d.Engine {
	case DBEnginePostgreSQL:
		driveType = "Kubernetes PostgreSQL"
	case DBEngineMariaDB:
		driveType = "Kubernetes MariaDB"
	}

	fsName := "server"
	if d.Scope == "database" && d.Database != "" {
		fsName = "database:" + d.Database
	}

	return fswire.DriveInfo{
		Letter:     d.Key(),
		Type:       driveType,
		VolumeName: d.Host + ":" + strconv.Itoa(d.Port),
		FileSystem: fsName,
	}
}

func databaseTargetEqual(a, b DatabaseTargetInfo) bool {
	if a.Namespace != b.Namespace ||
		a.Name != b.Name ||
		a.Generation != b.Generation ||
		a.Engine != b.Engine ||
		a.Host != b.Host ||
		a.Port != b.Port ||
		a.TLSMode != b.TLSMode ||
		a.CASecretName != b.CASecretName ||
		a.CASecretKey != b.CASecretKey ||
		a.SecretName != b.SecretName ||
		a.Username != b.Username ||
		a.UsernameKey != b.UsernameKey ||
		a.PasswordKey != b.PasswordKey ||
		a.Scope != b.Scope ||
		a.Database != b.Database ||
		a.TimeoutSeconds != b.TimeoutSeconds ||
		a.ClientImage != b.ClientImage ||
		a.ClientDir != b.ClientDir ||
		a.VersionPolicy != b.VersionPolicy ||
		a.StagingSizeLimit != b.StagingSizeLimit ||
		a.StagingStorageClass != b.StagingStorageClass ||
		a.StagingSize != b.StagingSize ||
		a.ServiceAccountName != b.ServiceAccountName ||
		a.RestoreEnabled != b.RestoreEnabled ||
		a.RestoreSecretName != b.RestoreSecretName ||
		a.RestoreUsername != b.RestoreUsername ||
		a.RestoreUsernameKey != b.RestoreUsernameKey ||
		a.RestorePasswordKey != b.RestorePasswordKey ||
		a.RestoreTimeoutSeconds != b.RestoreTimeoutSeconds ||
		a.ValidationErr != b.ValidationErr ||
		!slices.Equal(a.AllowRestoreToNamespaces, b.AllowRestoreToNamespaces) ||
		!ptrInt64Equal(a.RunAsUser, b.RunAsUser) ||
		!ptrInt64Equal(a.FSGroup, b.FSGroup) ||
		!stringMapEqual(a.PodLabels, b.PodLabels) ||
		!resourceReqEqual(a.Resources, b.Resources) {
		return false
	}
	return true
}

func ptrInt64Equal(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func stringMapEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

func resourceReqEqual(a, b *corev1.ResourceRequirements) bool {
	if a == nil || b == nil {
		return a == b
	}
	return resourceListEqual(a.Requests, b.Requests) && resourceListEqual(a.Limits, b.Limits)
}

func resourceListEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		bv, ok := b[k]
		if !ok || !v.Equal(bv) {
			return false
		}
	}
	return true
}

// UpdateDatabaseTargetStatus updates backup status subresource fields on a DatabaseBackupTarget CR.
func UpdateDatabaseTargetStatus(
	ctx context.Context,
	dynamicClient dynamic.Interface,
	d DatabaseTargetInfo,
	clusterName string,
	lastStatus string,
	lastTime *time.Time,
	msg string,
) error {
	return updateDatabaseTargetStatusFields(ctx, dynamicClient, d, clusterName, "lastBackupStatus", "lastBackupTime", "BackupFailed", lastStatus, lastTime, msg)
}

// UpdateDatabaseTargetRestoreStatus updates restore status subresource fields on a DatabaseBackupTarget CR.
func UpdateDatabaseTargetRestoreStatus(
	ctx context.Context,
	dynamicClient dynamic.Interface,
	d DatabaseTargetInfo,
	clusterName string,
	lastRestoreStatus string,
	lastRestoreTime *time.Time,
	msg string,
) error {
	return updateDatabaseTargetStatusFields(ctx, dynamicClient, d, clusterName, "lastRestoreStatus", "lastRestoreTime", "RestoreFailed", lastRestoreStatus, lastRestoreTime, msg)
}

func updateDatabaseTargetStatusFields(
	ctx context.Context,
	dynamicClient dynamic.Interface,
	d DatabaseTargetInfo,
	clusterName string,
	statusField string,
	timeField string,
	failedReason string,
	lastStatus string,
	lastTime *time.Time,
	msg string,
) error {
	if dynamicClient == nil || d.Namespace == "" || d.Name == "" {
		return nil
	}

	ready := d.ValidationErr == ""
	reason := "Ready"
	condStatus := "True"
	statusMessage := "target registered with PBS Plus"
	if !ready {
		reason = "ValidationFailed"
		condStatus = "False"
		statusMessage = d.ValidationErr
	} else if msg != "" {
		statusMessage = msg
	}
	if lastStatus == "Failed" && msg != "" {
		reason = failedReason
	}

	targetName := ""
	if clusterName != "" {
		targetName = clusterName + " - " + d.Key()
	}

	nowStr := time.Now().UTC().Format(time.RFC3339)

	for range 3 {
		cur, err := dynamicClient.Resource(DatabaseBackupTargetGVR).Namespace(d.Namespace).Get(ctx, d.Name, metav1.GetOptions{})
		if err != nil {
			if k8serrors.IsNotFound(err) {
				return nil
			}
			return err
		}

		statusMap, _, _ := unstructured.NestedMap(cur.Object, "status")
		if statusMap == nil {
			statusMap = map[string]any{}
		}
		statusMap["observedGeneration"] = cur.GetGeneration()
		statusMap["ready"] = ready
		statusMap["message"] = statusMessage
		if targetName != "" {
			statusMap["targetName"] = targetName
		}
		if lastStatus != "" {
			statusMap[statusField] = lastStatus
		}
		if lastTime != nil {
			statusMap[timeField] = lastTime.UTC().Format(time.RFC3339)
		}

		conds, _, _ := unstructured.NestedSlice(statusMap, "conditions")
		conds = upsertReadyCondition(conds, condStatus, reason, statusMessage, nowStr)
		statusMap["conditions"] = conds
		cur.Object["status"] = statusMap

		_, err = dynamicClient.Resource(DatabaseBackupTargetGVR).Namespace(d.Namespace).UpdateStatus(ctx, cur, metav1.UpdateOptions{})
		if err == nil {
			return nil
		}
		if !k8serrors.IsConflict(err) {
			return err
		}
	}
	return nil
}

func upsertReadyCondition(conds []any, status, reason, message, nowStr string) []any {
	next := map[string]any{
		"type":               "Ready",
		"status":             status,
		"reason":             reason,
		"message":            message,
		"lastTransitionTime": nowStr,
	}
	out := make([]any, 0, len(conds)+1)
	replaced := false
	for _, raw := range conds {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if m["type"] == "Ready" {
			if prev, _ := m["status"].(string); prev == status {
				if prevTime, ok := m["lastTransitionTime"].(string); ok && prevTime != "" {
					next["lastTransitionTime"] = prevTime
				}
			}
			out = append(out, next)
			replaced = true
			continue
		}
		out = append(out, m)
	}
	if !replaced {
		out = append(out, next)
	}
	return slices.Clip(out)
}
