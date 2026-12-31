//go:build linux

package coredb

import (
	"database/sql"
	"errors"
	"fmt"

	"github.com/pbs-plus/pbs-plus/internal/server/coredb/corequery"
	"github.com/pbs-plus/pbs-plus/internal/sqldb"
)

func scriptFromRow(row corequery.GetScriptRow) Script {
	return Script{
		Path:        row.Path,
		Description: sqldb.FromNullString(row.Description),
		JobCount:    int(row.JobCount),
		TargetCount: int(row.TargetCount),
	}
}

func (db *Store) CreateScript(tx *Transaction, script Script) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if script.Path == "" {
			return fmt.Errorf("script path empty")
		}

		if err := q.CreateScript(db.ctx, corequery.CreateScriptParams{
			Path:        script.Path,
			Description: sqldb.NullString(script.Description),
		}); err != nil {
			return fmt.Errorf("CreateScript: error inserting script: %w", err)
		}
		return nil
	})
}

func (db *Store) UpdateScript(tx *Transaction, script Script) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if script.Path == "" {
			return fmt.Errorf("script path empty")
		}

		if err := q.UpdateScript(db.ctx, corequery.UpdateScriptParams{
			Description: sqldb.NullString(script.Description),
			Path:        script.Path,
		}); err != nil {
			return fmt.Errorf("UpdateScript: error updating script: %w", err)
		}
		return nil
	})
}

func (db *Store) DeleteScript(tx *Transaction, name string) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		rowsAffected, err := q.DeleteScript(db.ctx, name)
		if err != nil {
			return fmt.Errorf("DeleteScript: error deleting script: %w", err)
		}
		if rowsAffected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (db *Store) GetScript(path string) (Script, error) {
	row, err := db.readQueries.GetScript(db.ctx, path)
	if errors.Is(err, sql.ErrNoRows) {
		return Script{}, ErrNotFound
	}
	if err != nil {
		return Script{}, fmt.Errorf("GetScript: error fetching script: %w", err)
	}

	return scriptFromRow(row), nil
}

func (db *Store) GetAllScripts() ([]Script, error) {
	rows, err := db.readQueries.ListAllScripts(db.ctx)
	if err != nil {
		return nil, fmt.Errorf("GetAllScripts: error querying scripts: %w", err)
	}

	scripts := make([]Script, len(rows))
	for i, row := range rows {
		scripts[i] = scriptFromRow(corequery.GetScriptRow(row))
	}

	return scripts, nil
}

type Script struct {
	Path        string `json:"path"`
	Description string `json:"description"`
	JobCount    int    `json:"job_count"`
	TargetCount int    `json:"target_count"`
	Script      string `json:"script"`
}
