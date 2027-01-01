//go:build linux

package snapshotmount

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pbs-plus/pxar/datastore"

	"github.com/pbs-plus/pbs-plus/internal/server/pbspublish"
)

func beginComposePublication(
	storeName, storeRoot, sourceNS, sourceType, sourceID string,
	sourceTime time.Time,
	targetNS, targetType, targetID, owner string,
) (*pbspublish.Publication, error) {
	if strings.ContainsAny(owner, "\r\n") || owner == "" {
		return nil, errors.New("local PBS token has no valid auth ID")
	}
	return pbspublish.BeginPublication(pbspublish.SnapshotOptions{
		StoreName:  storeName,
		StoreRoot:  storeRoot,
		Namespace:  targetNS,
		BackupType: targetType,
		BackupID:   targetID,
		Owner:      owner,
		Now:        time.Now(),
		BeforeSnapshot: func(p *pbspublish.Publication) error {
			sourceDir := filepath.Join(groupParentDir(storeRoot, sourceNS, sourceType, sourceID), DirTime(sourceTime.UTC()))
			sourceLock, err := pbspublish.AcquireBackupLock(
				storeName,
				sourceNS,
				filepath.Join(sourceType, sourceID, DirTime(sourceTime.UTC())),
				sourceDir,
				pbspublish.LockShared,
			)
			if err != nil {
				return fmt.Errorf("lock source snapshot: %w", err)
			}
			p.AddLock(sourceLock)
			return nil
		},
	})
}

func verifyComposeSource(sourceDir string, inSourceType, inSourceID string, sourceTime int64, indexPaths ...string) error {
	raw, err := os.ReadFile(filepath.Join(sourceDir, "index.json.blob"))
	if err != nil {
		return fmt.Errorf("read source manifest: %w", err)
	}
	data, err := datastore.DecodeBlob(nil, raw)
	if err != nil {
		return fmt.Errorf("decode source manifest: %w", err)
	}
	manifest, err := datastore.UnmarshalManifest(data)
	if err != nil {
		return err
	}
	if manifest.BackupType != inSourceType || manifest.BackupID != inSourceID || manifest.BackupTime != sourceTime {
		return errors.New("source manifest identity does not match selected snapshot")
	}
	for _, path := range indexPaths {
		idx, err := datastore.OpenDynamicIndex(path)
		if err != nil {
			return err
		}
		csum, size := idx.ComputeCsum()
		headerCSum := idx.IndexCsum()
		closeErr := idx.Close()
		if closeErr != nil {
			return closeErr
		}
		if csum != headerCSum {
			return fmt.Errorf("source index %s header checksum mismatch", filepath.Base(path))
		}
		if err := manifest.VerifyFile(filepath.Base(path), hex.EncodeToString(csum[:]), size); err != nil {
			return err
		}
		for _, file := range manifest.Files {
			if file.Filename == filepath.Base(path) && file.CryptMode != "" && file.CryptMode != string(datastore.CryptModeNone) {
				return fmt.Errorf("source index %s is encrypted", filepath.Base(path))
			}
		}
	}
	return nil
}

func verifyPublishedIndex(path string) error {
	idx, err := datastore.OpenDynamicIndex(path)
	if err != nil {
		return err
	}
	defer func() { _ = idx.Close() }()
	csum, _ := idx.ComputeCsum()
	if csum != idx.IndexCsum() {
		return fmt.Errorf("published index %s checksum mismatch", filepath.Base(path))
	}
	return nil
}
