package kafka

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/sternho/kafkaclient/internal/schemareg"
)

// Formats for displaying and producing keys and values.
const (
	FmtAuto   = "auto"
	FmtString = "string"
	FmtJSON   = "json"
	FmtHex    = "hex"
	FmtBase64 = "base64"
	FmtInt32  = "int32"
	FmtInt64  = "int64"
	FmtNull   = "null"
	// FmtSchema uses the Schema Registry (Confluent wire format).
	FmtSchema = "schema"
)

// Decoded is a key or value rendered as text.
type Decoded struct {
	Text       string `json:"text"`
	Format     string `json:"format"` // the format actually used
	Null       bool   `json:"null,omitempty"`
	SchemaID   int32  `json:"schemaId,omitempty"`   // Confluent wire format schema id, if detected
	SchemaType string `json:"schemaType,omitempty"` // AVRO, PROTOBUF or JSON when decoded via the registry
	SchemaInfo string `json:"schemaInfo,omitempty"` // Protobuf message name
	Error      string `json:"error,omitempty"`
}

// decode renders bytes, using the Schema Registry for wire-format data in
// auto and schema formats.
func (c *Conn) decode(ctx context.Context, b []byte, format string) Decoded {
	if format == FmtSchema || format == FmtAuto || format == "" {
		if id, _, ok := schemareg.SplitWire(b); ok && id > 0 && c.Registry != nil {
			d, err := c.Registry.DecodeWire(ctx, b)
			if err == nil {
				return Decoded{Text: d.Text, Format: FmtJSON, SchemaID: int32(d.SchemaID), SchemaType: d.Type, SchemaInfo: d.Info}
			}
			out := Decode(b, FmtHex)
			out.SchemaID = int32(id)
			out.Error = err.Error()
			return out
		}
	}
	if format == FmtSchema {
		out := Decode(b, FmtAuto)
		if b != nil {
			if c.Registry == nil {
				out.Error = "no Schema Registry configured for this cluster"
			} else {
				out.Error = "not in Schema Registry wire format"
			}
		}
		return out
	}
	return Decode(b, format)
}

func printable(s string) bool {
	for _, r := range s {
		if r == utf8.RuneError || (!unicode.IsPrint(r) && !unicode.IsSpace(r)) {
			return false
		}
	}
	return true
}

// Decode renders raw bytes in the requested format.
func Decode(b []byte, format string) Decoded {
	if b == nil {
		return Decoded{Null: true, Format: FmtNull}
	}
	switch format {
	case "", FmtAuto:
		s := string(b)
		if utf8.Valid(b) && printable(s) {
			if t := strings.TrimSpace(s); len(t) > 0 && (t[0] == '{' || t[0] == '[') && json.Valid(b) {
				return Decoded{Text: s, Format: FmtJSON}
			}
			return Decoded{Text: s, Format: FmtString}
		}
		// Confluent Schema Registry wire format: magic byte 0 + 4-byte schema id.
		if len(b) >= 5 && b[0] == 0 {
			return Decoded{Text: hex.EncodeToString(b[5:]), Format: FmtHex, SchemaID: int32(binary.BigEndian.Uint32(b[1:5]))}
		}
		return Decoded{Text: hex.EncodeToString(b), Format: FmtHex}
	case FmtString:
		return Decoded{Text: strings.ToValidUTF8(string(b), "\uFFFD"), Format: FmtString}
	case FmtJSON:
		if !json.Valid(b) {
			return Decoded{Text: strings.ToValidUTF8(string(b), "\uFFFD"), Format: FmtString, Error: "not valid JSON"}
		}
		return Decoded{Text: string(b), Format: FmtJSON}
	case FmtHex:
		return Decoded{Text: hex.EncodeToString(b), Format: FmtHex}
	case FmtBase64:
		return Decoded{Text: base64.StdEncoding.EncodeToString(b), Format: FmtBase64}
	case FmtInt32:
		if len(b) != 4 {
			return Decoded{Text: hex.EncodeToString(b), Format: FmtHex, Error: fmt.Sprintf("expected 4 bytes for int32, got %d", len(b))}
		}
		return Decoded{Text: strconv.FormatInt(int64(int32(binary.BigEndian.Uint32(b))), 10), Format: FmtInt32}
	case FmtInt64:
		if len(b) != 8 {
			return Decoded{Text: hex.EncodeToString(b), Format: FmtHex, Error: fmt.Sprintf("expected 8 bytes for int64, got %d", len(b))}
		}
		return Decoded{Text: strconv.FormatInt(int64(binary.BigEndian.Uint64(b)), 10), Format: FmtInt64}
	default:
		return Decoded{Text: hex.EncodeToString(b), Format: FmtHex, Error: "unknown format " + format}
	}
}

// Encode converts user text into bytes for producing.
func Encode(s *string, format string) ([]byte, error) {
	if s == nil || format == FmtNull {
		return nil, nil
	}
	switch format {
	case "", FmtString, FmtAuto:
		return []byte(*s), nil
	case FmtJSON:
		if !json.Valid([]byte(*s)) {
			return nil, fmt.Errorf("not valid JSON")
		}
		return []byte(*s), nil
	case FmtHex:
		return hex.DecodeString(strings.Join(strings.Fields(*s), ""))
	case FmtBase64:
		return base64.StdEncoding.DecodeString(strings.TrimSpace(*s))
	case FmtInt32:
		v, err := strconv.ParseInt(strings.TrimSpace(*s), 10, 32)
		if err != nil {
			return nil, err
		}
		return binary.BigEndian.AppendUint32(nil, uint32(int32(v))), nil
	case FmtInt64:
		v, err := strconv.ParseInt(strings.TrimSpace(*s), 10, 64)
		if err != nil {
			return nil, err
		}
		return binary.BigEndian.AppendUint64(nil, uint64(v)), nil
	}
	return nil, fmt.Errorf("unknown format %q", format)
}
