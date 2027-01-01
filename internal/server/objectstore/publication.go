//go:build linux

package objectstore

import (
	"errors"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/server/pbspublish"
)

func beginPublication(storeName, storeRoot string, bucket Bucket, owner string, now time.Time) (*pbspublish.Publication, error) {
	if strings.ContainsAny(owner, "\r\n") || owner == "" {
		return nil, errors.New("s3 credential has no valid PBS auth ID")
	}
	return pbspublish.BeginPublication(pbspublish.SnapshotOptions{
		StoreName:  storeName,
		StoreRoot:  storeRoot,
		Namespace:  bucket.Namespace,
		BackupType: bucket.BackupType,
		BackupID:   bucket.BackupID,
		Owner:      owner,
		Now:        now,
	})
}
