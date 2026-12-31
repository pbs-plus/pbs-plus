package pxarmount

import (
	"encoding/binary"
)

const (
	idKeyBytes       = 8
	nodeKeyLen       = len(prefixNode) + idKeyBytes
	prefixKeyLen     = nodeKeyLen + 1
	prefixUpperLen   = prefixKeyLen + 1
	lookupKeyBufSize = 128
)

func nodeKey(id int64) []byte {
	dst := make([]byte, 0, nodeKeyLen)
	dst = append(dst, prefixNode...)
	return binary.BigEndian.AppendUint64(dst, uint64(id))
}

func appendEdgePrefix(dst []byte, parentID int64) []byte {
	dst = append(dst, prefixEdge...)
	dst = binary.BigEndian.AppendUint64(dst, uint64(parentID))
	return append(dst, ':')
}

func appendEdgeKey(dst []byte, parentID int64, name string) []byte {
	dst = appendEdgePrefix(dst, parentID)
	return append(dst, name...)
}

func edgeKey(parentID int64, name string) []byte {
	return appendEdgeKey(make([]byte, 0, prefixKeyLen+len(name)), parentID, name)
}

func edgePrefix(parentID int64) []byte {
	return appendEdgePrefix(make([]byte, 0, prefixKeyLen), parentID)
}

func appendXAttrPrefix(dst []byte, nodeID int64) []byte {
	dst = append(dst, prefixXattr...)
	dst = binary.BigEndian.AppendUint64(dst, uint64(nodeID))
	return append(dst, ':')
}

func appendXAttrKey(dst []byte, nodeID int64, name string) []byte {
	dst = appendXAttrPrefix(dst, nodeID)
	return append(dst, name...)
}

func xattrKey(nodeID int64, name string) []byte {
	return appendXAttrKey(make([]byte, 0, prefixKeyLen+len(name)), nodeID, name)
}

func xattrPrefix(nodeID int64) []byte {
	return appendXAttrPrefix(make([]byte, 0, prefixKeyLen), nodeID)
}

func appendWhiteoutPrefix(dst []byte, parentID int64) []byte {
	dst = append(dst, prefixWhiteout...)
	dst = binary.BigEndian.AppendUint64(dst, uint64(parentID))
	return append(dst, ':')
}

func appendWhiteoutKey(dst []byte, parentID int64, name string) []byte {
	dst = appendWhiteoutPrefix(dst, parentID)
	return append(dst, name...)
}

func whiteoutKey(parentID int64, name string) []byte {
	return appendWhiteoutKey(make([]byte, 0, prefixKeyLen+len(name)), parentID, name)
}

func metaKey(key string) []byte {
	return append([]byte(prefixMeta), key...)
}

func nextNodeIDKey() []byte {
	return metaKey("next_node_id")
}

func checksumKey(id int64) []byte {
	dst := make([]byte, 0, nodeKeyLen)
	dst = append(dst, prefixCsum...)
	return binary.BigEndian.AppendUint64(dst, uint64(id))
}
