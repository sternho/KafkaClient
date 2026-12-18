//go:build !windows

package config

import (
	"errors"
	"strings"
)

// On non-Windows builds (development) secrets are only base64-obfuscated.
func encryptSecret(plain string) (string, error) {
	if plain == "" {
		return "", nil
	}
	return encodePlain(plain), nil
}

func decryptSecret(s string) (string, error) {
	if s == "" {
		return "", nil
	}
	if strings.HasPrefix(s, plainPrefix) {
		return decodePlain(s)
	}
	return "", errors.New("secret was encrypted with Windows DPAPI")
}
