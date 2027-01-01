//go:build linux

package coredb

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/server/coredb/corequery"
	"github.com/pbs-plus/pbs-plus/internal/sqldb"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

func exclusionFromRow(jobID, path string, comment sql.NullString) Exclusion {
	return Exclusion{
		JobID:   jobID,
		Path:    path,
		Comment: sqldb.FromNullString(comment),
	}
}

func (db *Store) CreateExclusion(tx *Transaction, exclusion Exclusion) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if exclusion.Path == "" {
			return fmt.Errorf("%w: path is empty", ErrValidationFailed)
		}

		exclusion.Path = strings.ReplaceAll(exclusion.Path, "\\", "/")
		if !validate.IsValidPattern(exclusion.Path) {
			return fmt.Errorf("CreateExclusion: invalid path pattern -> %s", exclusion.Path)
		}

		if err := q.CreateExclusion(db.ctx, corequery.CreateExclusionParams{
			JobID:   exclusion.JobID,
			Path:    exclusion.Path,
			Comment: sqldb.NullString(exclusion.Comment),
		}); err != nil {
			return fmt.Errorf("CreateExclusion: error inserting exclusion: %w", err)
		}
		return nil
	})
}

func (db *Store) GetAllGlobalExclusions() ([]Exclusion, error) {
	rows, err := db.readQueries.ListGlobalExclusions(db.ctx)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("GetAllGlobalExclusions: error querying exclusions: %w", err)
	}

	exclusions := make([]Exclusion, 0, len(rows))
	seenPaths := make(map[string]bool)

	for _, row := range rows {
		if seenPaths[row.Path] {
			continue
		}
		seenPaths[row.Path] = true
		exclusions = append(exclusions, exclusionFromRow("", row.Path, row.Comment))
	}

	return exclusions, nil
}

func (db *Store) GetExclusion(path string) (*Exclusion, error) {
	row, err := db.readQueries.GetExclusion(db.ctx, corequery.GetExclusionParams{
		JobID: "",
		Path:  path,
	})
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("GetExclusion: error fetching exclusion for path %s: %w", path, err)
	}

	excl := exclusionFromRow(row.JobID, row.Path, row.Comment)
	return &excl, nil
}

func (db *Store) UpdateExclusion(tx *Transaction, exclusion Exclusion) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if exclusion.Path == "" {
			return fmt.Errorf("%w: path is empty", ErrValidationFailed)
		}

		exclusion.Path = strings.ReplaceAll(exclusion.Path, "\\", "/")
		if !validate.IsValidPattern(exclusion.Path) {
			return fmt.Errorf("UpdateExclusion: invalid path pattern -> %s", exclusion.Path)
		}

		affected, err := q.UpdateExclusion(db.ctx, corequery.UpdateExclusionParams{
			Comment: sqldb.NullString(exclusion.Comment),
			JobID:   exclusion.JobID,
			Path:    exclusion.Path,
		})
		if err != nil {
			return fmt.Errorf("UpdateExclusion: error updating exclusion: %w", err)
		}
		if affected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (db *Store) DeleteExclusion(tx *Transaction, path string) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		path = strings.ReplaceAll(path, "\\", "/")

		if err := q.DeleteExclusion(db.ctx, corequery.DeleteExclusionParams{
			JobID: "",
			Path:  path,
		}); err != nil {
			return fmt.Errorf("DeleteExclusion: error deleting exclusion: %w", err)
		}
		return nil
	})
}

type Exclusion struct {
	Path    string `json:"path"`
	Comment string `json:"comment"`
	JobID   string `json:"job_id"`
}
