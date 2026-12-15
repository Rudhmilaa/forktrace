package id

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// New returns prefix_ plus 12 hex characters.
func New(prefix string) string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b[:]))
}
