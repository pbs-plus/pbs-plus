package pxarmount

import (
	"errors"

	"github.com/cockroachdb/pebble/v2"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pxar/format"
)

func (j *Journal) GetXAttr(nodeID int64, name string) ([]byte, error) {
	var overlayBuf [lookupKeyBufSize]byte
	j.mu.RLock()
	if v, ok := j.overlayGet(appendXAttrKey(overlayBuf[:0], nodeID, name)); ok {
		j.mu.RUnlock()
		if v == nil {
			return nil, nil
		}
		cp := make([]byte, len(v))
		copy(cp, v)
		return cp, nil
	}
	j.mu.RUnlock()

	val, closer, err := j.db.Get(xattrKey(nodeID, name))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := closer.Close(); err != nil {
			log.Error(err, "")
		}
	}()
	cp := make([]byte, len(val))
	copy(cp, val)
	return cp, nil
}

func (j *Journal) ListXAttrs(nodeID int64) ([]string, error) {
	var prefixBuf [prefixKeyLen]byte
	return j.listPrefixNames(appendXAttrPrefix(prefixBuf[:0], nodeID))
}

func (j *Journal) XAttrsForNode(nodeID int64) ([]format.XAttr, error) {
	var prefixBuf [prefixKeyLen]byte
	prefix := appendXAttrPrefix(prefixBuf[:0], nodeID)

	var xattrs []format.XAttr
	err := j.scanPrefix(prefix, func(nameBytes []byte, nameStr string, val []byte) {
		var nameCopy []byte
		if nameBytes != nil {
			nameCopy = make([]byte, len(nameBytes))
			copy(nameCopy, nameBytes)
		} else {
			nameCopy = []byte(nameStr)
		}
		value := make([]byte, len(val))
		copy(value, val)
		xattrs = append(xattrs, format.NewXAttr(nameCopy, value))
	})
	if err != nil {
		return nil, err
	}
	return xattrs, nil
}

func (j *Journal) SetXAttr(nodeID int64, name string, value []byte) error {
	cp := make([]byte, len(value))
	copy(cp, value)
	return j.txOne(pebbleSet{key: xattrKey(nodeID, name), value: cp})
}

func (j *Journal) RemoveXAttr(nodeID int64, name string) error {
	return j.txOne(pebbleSet{key: xattrKey(nodeID, name), delete: true})
}
