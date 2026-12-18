package config

import (
	"encoding/base64"
	"strings"
)

const plainPrefix = "b64:"

func encodePlain(s string) string {
	return plainPrefix + base64.StdEncoding.EncodeToString([]byte(s))
}

func decodePlain(s string) (string, error) {
	b, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, plainPrefix))
	return string(b), err
}
