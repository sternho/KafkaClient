//go:build windows

package config

import (
	"encoding/base64"
	"errors"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Secrets are encrypted with Windows DPAPI for the current user, so a copied
// config.yaml cannot be read by another Windows account or machine.
const dpapiPrefix = "dpapi:"

func encryptSecret(plain string) (string, error) {
	if plain == "" {
		return "", nil
	}
	in := []byte(plain)
	inBlob := windows.DataBlob{Size: uint32(len(in)), Data: &in[0]}
	var out windows.DataBlob
	if err := windows.CryptProtectData(&inBlob, nil, nil, 0, nil, windows.CRYPTPROTECT_UI_FORBIDDEN, &out); err != nil {
		return "", err
	}
	defer windows.LocalFree(windows.Handle(unsafe.Pointer(out.Data)))
	enc := unsafe.Slice(out.Data, out.Size)
	return dpapiPrefix + base64.StdEncoding.EncodeToString(enc), nil
}

func decryptSecret(s string) (string, error) {
	if s == "" {
		return "", nil
	}
	if strings.HasPrefix(s, plainPrefix) {
		return decodePlain(s)
	}
	if !strings.HasPrefix(s, dpapiPrefix) {
		return "", errors.New("unknown secret encoding")
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, dpapiPrefix))
	if err != nil || len(raw) == 0 {
		return "", errors.New("corrupt secret")
	}
	inBlob := windows.DataBlob{Size: uint32(len(raw)), Data: &raw[0]}
	var out windows.DataBlob
	if err := windows.CryptUnprotectData(&inBlob, nil, nil, 0, nil, windows.CRYPTPROTECT_UI_FORBIDDEN, &out); err != nil {
		return "", errors.New("encrypted by another Windows user or machine")
	}
	defer windows.LocalFree(windows.Handle(unsafe.Pointer(out.Data)))
	return string(unsafe.Slice(out.Data, out.Size)), nil
}
