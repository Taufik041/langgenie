package accounts

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"runtime"
	"strings"

	"golang.org/x/crypto/argon2"
)

const (
	maxPassword   = 256 // bytes
	argonMemoryKB = 19 * 1024
	argonTime     = 2
	argonThreads  = 1
	argonKeyLen   = 32
)

// each hash takes 19 MB and a core, so a burst of logins waits its turn
var hashing = make(chan struct{}, runtime.NumCPU())

var dummyHash = encode([]byte("0123456789abcdef"), make([]byte, argonKeyLen))

func derive(ctx context.Context, password string, salt []byte) ([]byte, error) {
	select {
	case hashing <- struct{}{}:
		defer func() { <-hashing }()
		return argon2.IDKey([]byte(password), salt, argonTime, argonMemoryKB, argonThreads, argonKeyLen), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func encode(salt, key []byte) string {
	b64 := base64.RawStdEncoding.EncodeToString
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version, argonMemoryKB, argonTime, argonThreads, b64(salt), b64(key))
}

func hashPassword(ctx context.Context, password string) (string, error) {
	salt := make([]byte, 16)
	rand.Read(salt)
	key, err := derive(ctx, password, salt)
	if err != nil {
		return "", err
	}
	return encode(salt, key), nil
}

func checkPassword(ctx context.Context, password, encoded string) (bool, error) {
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 {
		return false, fmt.Errorf("unreadable password hash")
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[4])
	if err != nil {
		return false, fmt.Errorf("unreadable password hash")
	}
	key, err := derive(ctx, password, salt)
	if err != nil {
		return false, err
	}
	// comparing whole strings also fails a hash made with other settings
	return subtle.ConstantTimeCompare([]byte(encode(salt, key)), []byte(encoded)) == 1, nil
}
