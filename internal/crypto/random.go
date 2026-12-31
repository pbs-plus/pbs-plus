package crypto

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
)

func SecureRandomBytes(n int) ([]byte, error) {
	b := make([]byte, n)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return nil, fmt.Errorf("crypto: generate random bytes: %w", err)
	}
	return b, nil
}

func SecureRandomString(n int) (string, error) {
	b, err := SecureRandomBytes(n)
	if err != nil {
		return "", err
	}
	return base64.URLEncoding.EncodeToString(b), nil
}

func SecureRandomInt(maxVal int64) (int64, error) {
	if maxVal <= 0 {
		return 0, fmt.Errorf("crypto: SecureRandomInt: max must be positive")
	}
	n := (maxVal-1)/256 + 1
	b := make([]byte, n)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return 0, fmt.Errorf("crypto: SecureRandomInt: %w", err)
	}
	var result int64
	for _, by := range b {
		result = (result*256 + int64(by)) % maxVal
	}
	return result, nil
}

const (
	float64PrecisionBits = 53
	float64ShiftBits     = 64 - float64PrecisionBits
)

func RandomFloat64() float64 {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return float64(binary.LittleEndian.Uint64(b[:])>>float64ShiftBits) / (1 << float64PrecisionBits)
}
