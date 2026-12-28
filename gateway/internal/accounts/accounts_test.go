package accounts

import (
	"context"
	"strings"
	"testing"
)

func TestPassword(t *testing.T) {
	ctx := context.Background()
	hash, err := hashPassword(ctx, "correct horse")
	if err != nil || !strings.HasPrefix(hash, "$argon2id$v=19$") {
		t.Fatalf("hash %q, %v", hash, err)
	}
	for password, want := range map[string]bool{"correct horse": true, "correct horsf": false, "": false} {
		if ok, err := checkPassword(ctx, password, hash); ok != want || err != nil {
			t.Errorf("checkPassword(%q) = %v, %v", password, ok, err)
		}
	}
	if _, err := checkPassword(ctx, "x", "junk"); err == nil {
		t.Error("a junk hash was accepted")
	}
}

func TestSignupCheck(t *testing.T) {
	good := Signup{Name: " Asha ", Email: " Asha@Example.com ", Password: "12345678"}
	if err := good.check(); err != nil || good.Email != "asha@example.com" || good.Name != "Asha" {
		t.Errorf("%+v, %v", good, err)
	}
	for _, bad := range []Signup{
		{Email: "a@b.co", Password: "12345678"},
		{Name: "A", Email: "a@b.co", Password: "1234567"},
		{Name: "A", Email: "a@b", Password: "12345678"},
		{Name: "A", Email: "A <a@b.co>", Password: "12345678"},
		{Name: "A\x00", Email: "a@b.co", Password: "12345678"},
		{Name: "A", Email: "a@b.co", Password: strings.Repeat("x", maxPassword+1)},
	} {
		if bad.check() == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}
