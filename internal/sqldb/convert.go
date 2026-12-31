package sqldb

import (
	"database/sql"
	"errors"
	"fmt"
	"time"

	"modernc.org/sqlite"
	"modernc.org/sqlite/lib"
)

func NullString(s string) sql.NullString {
	return sql.NullString{String: s, Valid: s != ""}
}

func FromNullString(ns sql.NullString) string {
	if ns.Valid {
		return ns.String
	}
	return ""
}

func NullInt64(v int64) sql.NullInt64 {
	return sql.NullInt64{Int64: v, Valid: true}
}

func FromNullInt64(ni sql.NullInt64) int64 {
	if ni.Valid {
		return ni.Int64
	}
	return 0
}

func BoolToNullInt64(b bool) sql.NullInt64 {
	v := int64(0)
	if b {
		v = 1
	}
	return sql.NullInt64{Int64: v, Valid: true}
}

func FromNullInt64ToBool(ni sql.NullInt64) bool {
	return ni.Valid && ni.Int64 != 0
}

func NullBool(b bool) sql.NullBool {
	return sql.NullBool{Bool: b, Valid: true}
}

func FromNullBool(nb sql.NullBool) bool {
	return nb.Valid && nb.Bool
}

func FromNullTime(ni sql.NullInt64) time.Time {
	if !ni.Valid {
		return time.Time{}
	}
	return time.Unix(ni.Int64, 0)
}

func IsUniqueConstraint(err error) bool {
	if sqlErr, ok := errors.AsType[*sqlite.Error](err); ok {
		code := sqlErr.Code()
		return code == sqlite3.SQLITE_CONSTRAINT_UNIQUE || code == sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY
	}
	return false
}

func RetryUniqueID(base string, maxAttempts int, exists func(id string) (bool, error)) (string, error) {
	if base == "" {
		return "", errors.New("base ID is empty")
	}
	if maxAttempts <= 0 {
		maxAttempts = 100
	}
	for idx := range maxAttempts {
		candidate := base
		if idx > 0 {
			candidate = fmt.Sprintf("%s-%d", base, idx)
		}
		taken, err := exists(candidate)
		if err != nil {
			return "", err
		}
		if !taken {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("failed to generate a unique ID after %d attempts", maxAttempts)
}
