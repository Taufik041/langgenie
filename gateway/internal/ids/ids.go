// Package ids makes identifiers and secrets.
package ids

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
)

func random(n int) []byte {
	b := make([]byte, n)
	rand.Read(b) // never fails: crypto/rand aborts the process instead
	return b
}

// New is prefix_ followed by 16 hex digits, the shape the API documents for request ids.
func New(prefix string) string { return prefix + "_" + hex.EncodeToString(random(8)) }

// Secret is a prefix followed by 256 random bits.
func Secret(prefix string) string {
	return prefix + base64.RawURLEncoding.EncodeToString(random(32))
}

// Hash is how secrets are stored. They are random and long, so a plain SHA-256 is enough.
func Hash(secret string) []byte {
	h := sha256.Sum256([]byte(secret))
	return h[:]
}
