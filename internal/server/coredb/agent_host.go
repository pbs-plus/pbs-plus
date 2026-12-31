//go:build linux

package coredb

import (
	"crypto/x509"
	"database/sql"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/server/coredb/corequery"
	"github.com/pbs-plus/pbs-plus/internal/sqldb"
)

func agentHostFromRow(row corequery.GetAgentHostRow) AgentHost {
	return AgentHost{
		Name:            row.Name,
		IP:              row.Ip,
		Auth:            sqldb.FromNullString(row.Auth),
		TokenUsed:       sqldb.FromNullString(row.TokenUsed),
		OperatingSystem: row.Os,
	}
}

func (db *Store) CreateAgentHost(tx *Transaction, host AgentHost) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if err := q.CreateAgentHost(db.ctx, corequery.CreateAgentHostParams{
			Name:      host.Name,
			Ip:        host.IP,
			Auth:      sqldb.NullString(host.Auth),
			TokenUsed: sqldb.NullString(host.TokenUsed),
			Os:        host.OperatingSystem,
		}); err != nil {
			return fmt.Errorf("CreateAgentHost: error inserting agent host: %w", err)
		}
		return nil
	})
}

func (db *Store) UpdateAgentHost(tx *Transaction, host AgentHost) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if err := q.UpdateAgentHost(db.ctx, corequery.UpdateAgentHostParams{
			Ip:        host.IP,
			Auth:      sqldb.NullString(host.Auth),
			TokenUsed: sqldb.NullString(host.TokenUsed),
			Os:        host.OperatingSystem,
			Name:      host.Name,
		}); err != nil {
			return fmt.Errorf("UpdateAgentHost: error updating agent host: %w", err)
		}
		return nil
	})
}

func (db *Store) DeleteAgentHost(tx *Transaction, name string) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		rowsAffected, err := q.DeleteAgentHost(db.ctx, name)
		if err != nil {
			return fmt.Errorf("DeleteAgentHost: error deleting agent host: %w", err)
		}
		if rowsAffected == 0 {
			return ErrAgentHostNotFound
		}
		return nil
	})
}

func (db *Store) GetAgentHost(name string) (AgentHost, error) {
	row, err := db.readQueries.GetAgentHost(db.ctx, name)
	if errors.Is(err, sql.ErrNoRows) {
		return AgentHost{}, ErrAgentHostNotFound
	}
	if err != nil {
		return AgentHost{}, fmt.Errorf("GetAgentHost: error fetching agent host: %w", err)
	}

	return agentHostFromRow(row), nil
}

func (db *Store) GetAgentHostAuth(hostname string) (string, error) {
	auth, err := db.readQueries.GetAgentHostAuth(db.ctx, hostname)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrAgentHostNotFound
	}
	if err != nil {
		return "", fmt.Errorf("GetAgentHostAuth: error fetching auth: %w", err)
	}

	return sqldb.FromNullString(auth), nil
}

func (db *Store) GetAgentHostAuths(hostname string) (string, string, error) {
	row, err := db.readQueries.GetAgentHostAuths(db.ctx, hostname)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", ErrAgentHostNotFound
	}
	if err != nil {
		return "", "", fmt.Errorf("GetAgentHostAuths: error fetching auth: %w", err)
	}

	return sqldb.FromNullString(row.Auth), sqldb.FromNullString(row.PrevAuth), nil
}

func ParseAgentAuthCert(value string) (*x509.Certificate, error) {
	decodedCert, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return nil, fmt.Errorf("auth: failed to decode certificate: %w", err)
	}

	block, _ := pem.Decode(decodedCert)
	if block != nil {
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("auth: failed to parse PEM certificate: %w", err)
		}

		return cert, nil
	}

	cert, err := x509.ParseCertificate(decodedCert)
	if err != nil {
		return nil, fmt.Errorf("auth: failed to parse raw certificate: %w", err)
	}

	return cert, nil
}

func certCurrentlyValid(cert *x509.Certificate, now time.Time) bool {
	return !now.Before(cert.NotBefore) && !now.After(cert.NotAfter)
}

func (db *Store) LoadAgentHostCert(hostname string) (*x509.Certificate, error) {
	authValue, err := db.GetAgentHostAuth(hostname)
	if err != nil {
		return nil, fmt.Errorf("failed to get auth values for hostname %s: %w", hostname, err)
	}

	cert, err := ParseAgentAuthCert(authValue)
	if err != nil {
		return nil, err
	}

	if !certCurrentlyValid(cert, time.Now()) {
		return nil, fmt.Errorf("certificate for hostname %s is expired or not yet valid", hostname)
	}

	return cert, nil
}

func (db *Store) LoadAgentHostCerts(hostname string) ([]*x509.Certificate, error) {
	authValue, prevAuthValue, err := db.GetAgentHostAuths(hostname)
	if err != nil {
		return nil, fmt.Errorf("failed to get auth values for hostname %s: %w", hostname, err)
	}

	now := time.Now()
	certs := make([]*x509.Certificate, 0, 2)
	for _, value := range []string{authValue, prevAuthValue} {
		if value == "" {
			continue
		}
		cert, err := ParseAgentAuthCert(value)
		if err != nil {
			continue
		}
		if !certCurrentlyValid(cert, now) {
			continue
		}
		certs = append(certs, cert)
	}

	if len(certs) == 0 {
		return nil, fmt.Errorf("no valid certificate pinned for hostname %s", hostname)
	}

	return certs, nil
}

func (db *Store) RotateAgentHostAuth(tx *Transaction, host AgentHost, prevAuth string) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if err := q.RotateAgentHostAuth(db.ctx, corequery.RotateAgentHostAuthParams{
			Ip:        host.IP,
			Auth:      sqldb.NullString(host.Auth),
			PrevAuth:  sqldb.NullString(prevAuth),
			TokenUsed: sqldb.NullString(host.TokenUsed),
			Os:        host.OperatingSystem,
			Name:      host.Name,
		}); err != nil {
			return fmt.Errorf("RotateAgentHostAuth: error rotating agent host auth: %w", err)
		}
		return nil
	})
}

func (db *Store) ClearAgentHostPrevAuth(tx *Transaction, name string) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if err := q.ClearAgentHostPrevAuth(db.ctx, name); err != nil {
			return fmt.Errorf("ClearAgentHostPrevAuth: error clearing previous agent host auth: %w", err)
		}
		return nil
	})
}
