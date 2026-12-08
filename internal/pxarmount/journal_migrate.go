package pxarmount

import (
	"errors"
	"fmt"
	"io/fs"

	pebblev1 "github.com/cockroachdb/pebble"
	vfsv1 "github.com/cockroachdb/pebble/vfs"
)

func upgradeLegacyJournal(dir string) error {
	desc, err := pebblev1.Peek(dir, vfsv1.Default)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("upgrade legacy journal: %w", err)
	}
	if !desc.Exists || desc.FormatMajorVersion >= pebblev1.FormatPrePebblev1MarkedCompacted {
		return nil
	}
	db, err := pebblev1.Open(dir, &pebblev1.Options{
		FS:                 vfsv1.Default,
		FormatMajorVersion: pebblev1.FormatPrePebblev1MarkedCompacted,
		MemTableSize:       4 << 20,
	})
	if err != nil {
		return fmt.Errorf("upgrade legacy journal: %w", err)
	}
	if err := db.Flush(); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		return fmt.Errorf("upgrade legacy journal: %w", err)
	}
	if err := db.Close(); err != nil {
		return fmt.Errorf("upgrade legacy journal: %w", err)
	}
	return nil
}
