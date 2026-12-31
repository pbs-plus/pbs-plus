//go:build linux

package coredb

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/server/coredb/corequery"
	"github.com/pbs-plus/pbs-plus/internal/sqldb"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

func normalizeTarget(target *Target) error {
	if target.Name == "" {
		return errors.New("target name is required")
	}

	switch target.Type {
	case "local":
		target.Type = TargetTypeFilesystem
		target.Access = FilesystemAccessLocal
	case "agent":
		target.Type = TargetTypeFilesystem
		target.Access = FilesystemAccessAgent
	default:
	}

	if target.Type == "" {
		if target.AgentHost.Name != "" {
			target.Type = TargetTypeFilesystem
			target.Access = FilesystemAccessAgent
		} else if _, err := ParseS3Url(target.Path); err == nil {
			target.Type = TargetTypeS3
		} else {
			target.Type = TargetTypeFilesystem
			target.Access = FilesystemAccessLocal
		}
	}

	switch target.Type {
	case TargetTypeFilesystem:
		if target.Access == "" {
			if target.AgentHost.Name != "" {
				target.Access = FilesystemAccessAgent
			} else {
				target.Access = FilesystemAccessLocal
			}
		}

		switch target.Access {
		case FilesystemAccessLocal:
			if target.AgentHost.Name != "" {
				return errors.New("local filesystem target cannot have an agent host")
			}
			if target.Path == "" {
				return errors.New("target path empty and no agent host specified")
			}
			if !validate.ValidateTargetPath(target.Path) {
				return fmt.Errorf("invalid target path: %s", target.Path)
			}
		case FilesystemAccessAgent:
			if target.AgentHost.Name == "" {
				return errors.New("agent filesystem target requires an agent host")
			}
		default:
			return fmt.Errorf("unsupported filesystem access %q", target.Access)
		}
	case TargetTypeS3:
		if target.AgentHost.Name != "" {
			return errors.New("S3 target cannot have an agent host")
		}
		if _, err := ParseS3Url(target.Path); err != nil {
			return fmt.Errorf("invalid S3 target URL: %w", err)
		}
		target.Access = ""
	case TargetTypePostgreSQL:
		if err := normalizeDatabaseTarget(target, 5432); err != nil {
			return err
		}
		if target.DatabaseTLSMode == "" {
			target.DatabaseTLSMode = "prefer"
		}
	case TargetTypeMySQL:
		if err := normalizeDatabaseTarget(target, 3306); err != nil {
			return err
		}
		if target.DatabaseVariant == "" {
			target.DatabaseVariant = "mysql"
		}
		if target.DatabaseVariant != "mysql" && target.DatabaseVariant != "mariadb" {
			return fmt.Errorf("unsupported MySQL variant %q", target.DatabaseVariant)
		}
		if target.DatabaseClientFamily == "" {
			target.DatabaseClientFamily = target.DatabaseVariant
		}
		if target.DatabaseClientFamily != "mysql" && target.DatabaseClientFamily != "mariadb" {
			return fmt.Errorf("unsupported MySQL client family %q", target.DatabaseClientFamily)
		}
		if target.DatabaseTLSMode == "" {
			target.DatabaseTLSMode = "preferred"
		}
	case TargetTypeLDAP:
		if err := normalizeLdapTarget(target); err != nil {
			return err
		}
	case TargetTypeDovecot:
		if err := normalizeDovecotTarget(target); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported target type %q", target.Type)
	}

	return nil
}

func normalizeDatabaseTarget(target *Target, defaultPort int) error {
	if target.AgentHost.Name != "" {
		return errors.New("database target cannot have an agent host")
	}
	if target.DatabaseHost == "" {
		return errors.New("database target host is required")
	}
	if target.DatabaseUsername == "" {
		return errors.New("database target username is required")
	}
	if target.DatabasePort == 0 {
		target.DatabasePort = defaultPort
	}
	if target.DatabasePort < 1 || target.DatabasePort > 65535 {
		return fmt.Errorf("invalid database target port %d", target.DatabasePort)
	}
	if target.DatabaseDefaultClientDir != "" && !filepath.IsAbs(target.DatabaseDefaultClientDir) {
		return errors.New("database target client directory must be absolute")
	}
	if target.DatabaseCACertificate != "" && !filepath.IsAbs(target.DatabaseCACertificate) {
		return errors.New("database target CA certificate path must be absolute")
	}

	target.Access = ""
	target.Path = ""
	return nil
}

func normalizeLdapTarget(target *Target) error {
	if err := normalizeDatabaseTarget(target, 389); err != nil {
		return err
	}
	switch target.DatabaseTLSMode {
	case "":
		target.DatabaseTLSMode = "starttls"
	case "disabled", "starttls", "ldaps":
	default:
		return fmt.Errorf("unsupported LDAP TLS mode %q", target.DatabaseTLSMode)
	}
	if target.LdapBaseDN == "" {
		return errors.New("LDAP target base DN is required")
	}
	return nil
}

func normalizeDovecotTarget(target *Target) error {
	if target.AgentHost.Name != "" {
		return errors.New("dovecot target cannot have an agent host")
	}
	if target.DatabaseHost == "" {
		return errors.New("dovecot target host is required")
	}
	if target.DatabasePort == 0 {
		target.DatabasePort = 24245
	}
	if target.DatabasePort < 1 || target.DatabasePort > 65535 {
		return fmt.Errorf("invalid Dovecot target port %d", target.DatabasePort)
	}
	if target.DovecotAPIPort < 0 || target.DovecotAPIPort > 65535 {
		return fmt.Errorf("invalid Dovecot target API port %d", target.DovecotAPIPort)
	}
	if target.DatabaseDefaultClientDir != "" && !filepath.IsAbs(target.DatabaseDefaultClientDir) {
		return errors.New("dovecot target client directory must be absolute")
	}
	if target.DatabaseCACertificate != "" && !filepath.IsAbs(target.DatabaseCACertificate) {
		return errors.New("dovecot target CA certificate path must be absolute")
	}
	target.Access = ""
	target.Path = ""
	return nil
}

func (db *Store) storeTargetDetails(q *corequery.Queries, target Target) error {
	switch target.Type {
	case TargetTypeFilesystem:
		if err := q.DeleteTargetS3(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetPostgreSQL(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetMySQL(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetLdap(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetDovecot(db.ctx, target.Name); err != nil {
			return err
		}
		return q.UpsertTargetFilesystem(db.ctx, corequery.UpsertTargetFilesystemParams{
			TargetName:       target.Name,
			Access:           string(target.Access),
			Path:             target.Path,
			AgentHost:        sqldb.NullString(target.AgentHost.Name),
			VolumeID:         sqldb.NullString(target.VolumeID),
			VolumeType:       sqldb.NullString(target.VolumeType),
			VolumeName:       sqldb.NullString(target.VolumeName),
			VolumeFs:         sqldb.NullString(target.VolumeFS),
			VolumeTotalBytes: sqldb.NullInt64(int64(target.VolumeTotalBytes)),
			VolumeUsedBytes:  sqldb.NullInt64(int64(target.VolumeUsedBytes)),
			VolumeFreeBytes:  sqldb.NullInt64(int64(target.VolumeFreeBytes)),
			VolumeTotal:      sqldb.NullString(target.VolumeTotal),
			VolumeUsed:       sqldb.NullString(target.VolumeUsed),
			VolumeFree:       sqldb.NullString(target.VolumeFree),
		})
	case TargetTypeS3:
		if err := q.DeleteTargetFilesystem(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetPostgreSQL(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetMySQL(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetLdap(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetDovecot(db.ctx, target.Name); err != nil {
			return err
		}
		return q.UpsertTargetS3(db.ctx, corequery.UpsertTargetS3Params{
			TargetName: target.Name,
			Url:        target.Path,
		})
	case TargetTypePostgreSQL:
		if err := q.DeleteTargetFilesystem(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetS3(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetMySQL(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetLdap(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetDovecot(db.ctx, target.Name); err != nil {
			return err
		}
		return q.UpsertTargetPostgreSQL(db.ctx, corequery.UpsertTargetPostgreSQLParams{
			TargetName:       target.Name,
			Host:             target.DatabaseHost,
			Port:             int64(target.DatabasePort),
			Username:         target.DatabaseUsername,
			SslMode:          target.DatabaseTLSMode,
			CaCertificate:    target.DatabaseCACertificate,
			DefaultClientDir: target.DatabaseDefaultClientDir,
		})
	case TargetTypeMySQL:
		if err := q.DeleteTargetFilesystem(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetS3(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetPostgreSQL(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetLdap(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetDovecot(db.ctx, target.Name); err != nil {
			return err
		}
		return q.UpsertTargetMySQL(db.ctx, corequery.UpsertTargetMySQLParams{
			TargetName:          target.Name,
			Variant:             target.DatabaseVariant,
			Host:                target.DatabaseHost,
			Port:                int64(target.DatabasePort),
			Username:            target.DatabaseUsername,
			TlsMode:             target.DatabaseTLSMode,
			CaCertificate:       target.DatabaseCACertificate,
			DefaultClientFamily: target.DatabaseClientFamily,
			DefaultClientDir:    target.DatabaseDefaultClientDir,
		})
	case TargetTypeLDAP:
		if err := q.DeleteTargetFilesystem(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetS3(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetPostgreSQL(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetMySQL(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetDovecot(db.ctx, target.Name); err != nil {
			return err
		}
		return q.UpsertTargetLdap(db.ctx, corequery.UpsertTargetLdapParams{
			TargetName:       target.Name,
			Host:             target.DatabaseHost,
			Port:             int64(target.DatabasePort),
			Username:         target.DatabaseUsername,
			TlsMode:          target.DatabaseTLSMode,
			CaCertificate:    target.DatabaseCACertificate,
			BaseDn:           target.LdapBaseDN,
			DefaultClientDir: target.DatabaseDefaultClientDir,
		})
	case TargetTypeDovecot:
		if err := q.DeleteTargetFilesystem(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetS3(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetPostgreSQL(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetMySQL(db.ctx, target.Name); err != nil {
			return err
		}
		if err := q.DeleteTargetLdap(db.ctx, target.Name); err != nil {
			return err
		}
		return q.UpsertTargetDovecot(db.ctx, corequery.UpsertTargetDovecotParams{
			TargetName:       target.Name,
			Host:             target.DatabaseHost,
			Port:             int64(target.DatabasePort),
			ApiPort:          int64(target.DovecotAPIPort),
			CaCertificate:    target.DatabaseCACertificate,
			DefaultClientDir: target.DatabaseDefaultClientDir,
		})
	default:
		return fmt.Errorf("unsupported target type %q", target.Type)
	}
}

type targetRow struct {
	Name                        string
	TargetType                  string
	FilesystemAccess            string
	Path                        string
	AgentName                   sql.NullString
	AgentIP                     sql.NullString
	AgentAuth                   sql.NullString
	AgentTokenUsed              sql.NullString
	AgentOS                     sql.NullString
	VolumeID                    sql.NullString
	MountScript                 string
	VolumeType                  sql.NullString
	VolumeName                  sql.NullString
	VolumeFS                    sql.NullString
	VolumeTotalBytes            sql.NullInt64
	VolumeUsedBytes             sql.NullInt64
	VolumeFreeBytes             sql.NullInt64
	VolumeTotal                 sql.NullString
	VolumeUsed                  sql.NullString
	VolumeFree                  sql.NullString
	JobCount                    int64
	DatabaseHost                string
	DatabasePort                int64
	DovecotAPIPort              int64
	DatabaseUsername            string
	DatabaseTLSMode             string
	DatabaseCACertificate       string
	DatabaseDefaultClientDir    string
	DatabaseVariant             string
	DatabaseDefaultClientFamily string
	LDAPBaseDN                  string
}

func targetFromFields(r targetRow) Target {
	target := Target{
		Name:   r.Name,
		Type:   TargetType(r.TargetType),
		Access: FilesystemAccess(r.FilesystemAccess),
		Path:   r.Path,
		AgentHost: AgentHost{
			Name:            r.AgentName.String,
			IP:              r.AgentIP.String,
			Auth:            r.AgentAuth.String,
			TokenUsed:       r.AgentTokenUsed.String,
			OperatingSystem: r.AgentOS.String,
		},
		VolumeID:                 sqldb.FromNullString(r.VolumeID),
		VolumeType:               sqldb.FromNullString(r.VolumeType),
		VolumeName:               sqldb.FromNullString(r.VolumeName),
		VolumeFS:                 sqldb.FromNullString(r.VolumeFS),
		VolumeTotalBytes:         int(sqldb.FromNullInt64(r.VolumeTotalBytes)),
		VolumeUsedBytes:          int(sqldb.FromNullInt64(r.VolumeUsedBytes)),
		VolumeFreeBytes:          int(sqldb.FromNullInt64(r.VolumeFreeBytes)),
		VolumeTotal:              sqldb.FromNullString(r.VolumeTotal),
		VolumeUsed:               sqldb.FromNullString(r.VolumeUsed),
		VolumeFree:               sqldb.FromNullString(r.VolumeFree),
		MountScript:              r.MountScript,
		JobCount:                 int(r.JobCount),
		DatabaseHost:             r.DatabaseHost,
		DatabasePort:             int(r.DatabasePort),
		DatabaseUsername:         r.DatabaseUsername,
		DatabaseTLSMode:          r.DatabaseTLSMode,
		DatabaseCACertificate:    r.DatabaseCACertificate,
		DatabaseDefaultClientDir: r.DatabaseDefaultClientDir,
		DatabaseVariant:          r.DatabaseVariant,
		DatabaseClientFamily:     r.DatabaseDefaultClientFamily,
		LdapBaseDN:               r.LDAPBaseDN,
		DovecotAPIPort:           int(r.DovecotAPIPort),
	}
	target.populateInfo()
	return target
}

func targetFromRow(row corequery.GetTargetRow) Target {
	return targetFromFields(targetRow{
		Name:                        row.Name,
		TargetType:                  row.TargetType,
		FilesystemAccess:            row.FilesystemAccess,
		Path:                        row.Path,
		AgentName:                   row.AgentName,
		AgentIP:                     row.AgentIp,
		AgentAuth:                   row.AgentAuth,
		AgentTokenUsed:              row.AgentTokenUsed,
		AgentOS:                     row.AgentOs,
		VolumeID:                    row.VolumeID,
		MountScript:                 row.MountScript,
		VolumeType:                  row.VolumeType,
		VolumeName:                  row.VolumeName,
		VolumeFS:                    row.VolumeFs,
		VolumeTotalBytes:            row.VolumeTotalBytes,
		VolumeUsedBytes:             row.VolumeUsedBytes,
		VolumeFreeBytes:             row.VolumeFreeBytes,
		VolumeTotal:                 row.VolumeTotal,
		VolumeUsed:                  row.VolumeUsed,
		VolumeFree:                  row.VolumeFree,
		JobCount:                    row.JobCount,
		DatabaseHost:                row.DatabaseHost,
		DatabasePort:                row.DatabasePort,
		DovecotAPIPort:              row.DovecotApiPort,
		DatabaseUsername:            row.DatabaseUsername,
		DatabaseTLSMode:             row.DatabaseTlsMode,
		DatabaseCACertificate:       row.DatabaseCaCertificate,
		DatabaseDefaultClientDir:    row.DatabaseDefaultClientDir,
		DatabaseVariant:             row.DatabaseVariant,
		DatabaseDefaultClientFamily: row.DatabaseDefaultClientFamily,
		LDAPBaseDN:                  row.LdapBaseDn,
	})
}

func (db *Store) CreateTarget(tx *Transaction, target Target) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if err := normalizeTarget(&target); err != nil {
			return fmt.Errorf("CreateTarget: %w", err)
		}

		if err := q.CreateTarget(db.ctx, corequery.CreateTargetParams{
			Name:        target.Name,
			TargetType:  string(target.Type),
			MountScript: target.MountScript,
		}); err != nil {
			return fmt.Errorf("CreateTarget: error inserting target: %w", err)
		}
		if err := db.storeTargetDetails(q, target); err != nil {
			return fmt.Errorf("CreateTarget: error storing target details: %w", err)
		}
		return nil
	})
}

func (db *Store) UpdateTarget(tx *Transaction, target Target) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if err := normalizeTarget(&target); err != nil {
			return fmt.Errorf("UpdateTarget: %w", err)
		}

		if err := q.UpdateTarget(db.ctx, corequery.UpdateTargetParams{
			TargetType:  string(target.Type),
			MountScript: target.MountScript,
			Name:        target.Name,
		}); err != nil {
			return fmt.Errorf("UpdateTarget: error updating target: %w", err)
		}
		if err := db.storeTargetDetails(q, target); err != nil {
			return fmt.Errorf("UpdateTarget: error storing target details: %w", err)
		}
		return nil
	})
}

func (db *Store) UpsertTarget(tx *Transaction, target Target) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if err := normalizeTarget(&target); err != nil {
			return fmt.Errorf("UpsertTarget: %w", err)
		}

		if err := q.UpsertTarget(db.ctx, corequery.UpsertTargetParams{
			Name:        target.Name,
			TargetType:  string(target.Type),
			MountScript: target.MountScript,
		}); err != nil {
			return fmt.Errorf("UpsertTarget: error upserting target: %w", err)
		}
		if err := db.storeTargetDetails(q, target); err != nil {
			return fmt.Errorf("UpsertTarget: error storing target details: %w", err)
		}
		return nil
	})
}

func (db *Store) AddS3Secret(tx *Transaction, targetName string, secret string) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		encrypted, err := Encrypt(secret)
		if err != nil {
			return fmt.Errorf("AddS3Secret: error encrypting secret: %w", err)
		}

		rows, err := q.UpdateTargetS3Secret(db.ctx, corequery.UpdateTargetS3SecretParams{
			Secret:     encrypted,
			TargetName: targetName,
		})
		if err != nil {
			return fmt.Errorf("AddS3Secret: error adding secret to target: %w", err)
		}
		if rows == 0 {
			return fmt.Errorf("AddS3Secret: target %q is not an S3 target", targetName)
		}
		return nil
	})
}

func (db *Store) DeleteTarget(tx *Transaction, name string) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		rowsAffected, err := q.DeleteTarget(db.ctx, name)
		if err != nil {
			return fmt.Errorf("DeleteTarget: error deleting target: %w", err)
		}
		if rowsAffected == 0 {
			return ErrTargetNotFound
		}
		return nil
	})
}

func (db *Store) GetTarget(name string) (Target, error) {
	row, err := db.readQueries.GetTarget(db.ctx, name)
	if errors.Is(err, sql.ErrNoRows) {
		return Target{}, ErrTargetNotFound
	}
	if err != nil {
		return Target{}, fmt.Errorf("GetTarget: error fetching target: %w", err)
	}

	return targetFromRow(row), nil
}

func (db *Store) GetS3Secret(name string) (string, error) {
	encrypted, err := db.readQueries.GetTargetS3Secret(db.ctx, name)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrSecretNotFound
	}
	if err != nil {
		return "", fmt.Errorf("GetS3Secret: error fetching target: %w", err)
	}

	if encrypted == "" {
		return "", ErrSecretNotFound
	}

	decrypted, err := Decrypt(encrypted)
	if err != nil {
		return "", fmt.Errorf("GetS3Secret: failed to decrypt secret: %w", err)
	}

	return decrypted, nil
}

func (db *Store) AddDatabasePassword(tx *Transaction, targetName string, password string) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		encrypted, err := Encrypt(password)
		if err != nil {
			return fmt.Errorf("AddDatabasePassword: error encrypting password: %w", err)
		}

		rows, err := q.UpdateTargetPostgreSQLPassword(db.ctx, corequery.UpdateTargetPostgreSQLPasswordParams{
			Password:   encrypted,
			TargetName: targetName,
		})
		if err != nil {
			return fmt.Errorf("AddDatabasePassword: error updating PostgreSQL target: %w", err)
		}
		if rows == 0 {
			rows, err = q.UpdateTargetMySQLPassword(db.ctx, corequery.UpdateTargetMySQLPasswordParams{
				Password:   encrypted,
				TargetName: targetName,
			})
			if err != nil {
				return fmt.Errorf("AddDatabasePassword: error updating MySQL target: %w", err)
			}
		}
		if rows == 0 {
			rows, err = q.UpdateTargetLdapPassword(db.ctx, corequery.UpdateTargetLdapPasswordParams{
				Password:   encrypted,
				TargetName: targetName,
			})
			if err != nil {
				return fmt.Errorf("AddDatabasePassword: error updating LDAP target: %w", err)
			}
		}
		if rows == 0 {
			rows, err = q.UpdateTargetDovecotPassword(db.ctx, corequery.UpdateTargetDovecotPasswordParams{
				Password:   encrypted,
				TargetName: targetName,
			})
			if err != nil {
				return fmt.Errorf("AddDatabasePassword: error updating Dovecot target: %w", err)
			}
		}
		if rows == 0 {
			return fmt.Errorf("AddDatabasePassword: target %q has no password", targetName)
		}
		return nil
	})
}

func (db *Store) GetDatabasePassword(name string) (string, error) {
	target, err := db.GetTarget(name)
	if err != nil {
		return "", err
	}

	var encrypted string
	switch target.Type {
	case TargetTypePostgreSQL:
		encrypted, err = db.readQueries.GetTargetPostgreSQLPassword(db.ctx, name)
	case TargetTypeMySQL:
		encrypted, err = db.readQueries.GetTargetMySQLPassword(db.ctx, name)
	case TargetTypeLDAP:
		encrypted, err = db.readQueries.GetTargetLdapPassword(db.ctx, name)
	case TargetTypeDovecot:
		encrypted, err = db.readQueries.GetTargetDovecotPassword(db.ctx, name)
	default:
		return "", fmt.Errorf("GetDatabasePassword: target %q has no password", name)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrSecretNotFound
	}
	if err != nil {
		return "", fmt.Errorf("GetDatabasePassword: error fetching target: %w", err)
	}
	if encrypted == "" {
		return "", ErrSecretNotFound
	}

	decrypted, err := Decrypt(encrypted)
	if err != nil {
		return "", fmt.Errorf("GetDatabasePassword: failed to decrypt password: %w", err)
	}
	return decrypted, nil
}

func (db *Store) GetAllTargets() ([]Target, error) {
	rows, err := db.readQueries.ListAllTargets(db.ctx)
	if err != nil {
		return nil, fmt.Errorf("GetAllTargets: error querying targets: %w", err)
	}

	targets := make([]Target, 0, len(rows))
	for _, row := range rows {
		targets = append(targets, targetFromRow(corequery.GetTargetRow(row)))
	}

	return targets, nil
}

func (t *Target) populateInfo() {
	if !t.IsS3() {
		t.S3Info = nil
		return
	}

	if s3Info, err := ParseS3Url(t.Path); err == nil {
		t.S3Info = s3Info
	}
}

func (t *Target) GetAgentHostPath() string {
	hostPath := ""
	if t.AgentHost.Name != "" {
		res := strings.ToLower(t.VolumeID)
		switch {
		case res == "root":
			hostPath = "/"
		case t.AgentHost.OperatingSystem == "windows":
			hostPath = res + ":\\"
		default:
			hostPath = res
		}
	}

	return hostPath
}

func (t *Target) GetHostname() string {
	if t.AgentHost.Name != "" {
		return t.AgentHost.Name
	}

	return t.Name
}

func (t *Target) LegacyType() string {
	if t.IsAgent() {
		return "agent"
	}
	if t.IsLocal() {
		return "local"
	}
	return string(t.Type)
}

func (t *Target) IsFilesystem() bool {
	return t.Type == TargetTypeFilesystem
}

func (t *Target) IsAgent() bool {
	return t.IsFilesystem() && t.Access == FilesystemAccessAgent
}

func (t *Target) IsS3() bool {
	return t.Type == TargetTypeS3
}

func (t *Target) IsLocal() bool {
	return t.IsFilesystem() && t.Access == FilesystemAccessLocal
}

func (t *Target) IsDatabase() bool {
	return t.Type == TargetTypePostgreSQL || t.Type == TargetTypeMySQL || t.Type == TargetTypeLDAP
}

// IsAgentDatabase reports whether the target is a remote Kubernetes database registered via an agent.
func (t *Target) IsAgentDatabase() bool {
	return t.IsAgent() && strings.HasPrefix(t.VolumeID, "db/")
}

// EffectiveDatabaseEngine returns the underlying database engine ("postgresql", "mysql", or "ldap")
// for both native database targets and Kubernetes agent database targets.
func (t *Target) EffectiveDatabaseEngine() string {
	switch t.Type {
	case TargetTypePostgreSQL:
		return "postgresql"
	case TargetTypeMySQL:
		return "mysql"
	case TargetTypeLDAP:
		return "ldap"
	default:
	}
	if t.IsAgentDatabase() {
		vt := strings.ToLower(strings.TrimSpace(t.VolumeType))
		switch {
		case strings.Contains(vt, "postgres"):
			return "postgresql"
		case strings.Contains(vt, "mysql"), strings.Contains(vt, "mariadb"):
			return "mysql"
		}
	}
	return ""
}

func (t *Target) IsStructured() bool {
	return t.IsDatabase() || t.IsDovecot()
}

func (t *Target) IsLdap() bool {
	return t.Type == TargetTypeLDAP
}

func (t *Target) IsDovecot() bool {
	return t.Type == TargetTypeDovecot
}

type Target struct {
	Name                     string           `json:"name"`
	Type                     TargetType       `json:"target_type"`
	Access                   FilesystemAccess `json:"access,omitempty"`
	Path                     string           `json:"path"`
	AgentHost                AgentHost        `json:"agent_host"`
	VolumeID                 string           `json:"volume_id,omitempty"`
	MountScript              string           `json:"mount_script"`
	AgentVersion             string           `json:"agent_version"`
	ConnectionStatus         bool             `json:"connection_status"`
	JobCount                 int              `json:"job_count"`
	VolumeType               string           `json:"volume_type"`
	VolumeName               string           `json:"volume_name"`
	VolumeFS                 string           `json:"volume_fs"`
	VolumeTotalBytes         int              `json:"volume_total_bytes,omitempty"`
	VolumeUsedBytes          int              `json:"volume_used_bytes,omitempty"`
	VolumeFreeBytes          int              `json:"volume_free_bytes,omitempty"`
	VolumeTotal              string           `json:"volume_total"`
	VolumeUsed               string           `json:"volume_used"`
	VolumeFree               string           `json:"volume_free"`
	S3Info                   *S3Url           `json:"s3_info"`
	DatabaseHost             string           `json:"database_host,omitempty"`
	DatabasePort             int              `json:"database_port,omitempty"`
	DatabaseUsername         string           `json:"database_username,omitempty"`
	DatabaseTLSMode          string           `json:"database_tls_mode,omitempty"`
	DatabaseCACertificate    string           `json:"database_ca_certificate,omitempty"`
	DatabaseDefaultClientDir string           `json:"database_default_client_dir,omitempty"`
	DatabaseVariant          string           `json:"database_variant,omitempty"`
	DatabaseClientFamily     string           `json:"database_default_client_family,omitempty"`
	LdapBaseDN               string           `json:"ldap_base_dn,omitempty"`
	DovecotAPIPort           int              `json:"dovecot_api_port,omitempty"`
}

type AgentHost struct {
	Name            string `json:"name"`
	IP              string `json:"ip"`
	Auth            string `json:"-"`
	TokenUsed       string `json:"-"`
	OperatingSystem string `json:"os"`
}

type TargetType string
