package schemareg

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// Codec converts between JSON text and one schema's binary payload (the
// bytes after the 5-byte Confluent header).
type Codec interface {
	// Decode returns JSON text and, for Protobuf, the message name.
	Decode(payload []byte) (text, info string, err error)
	// Encode serializes JSON text; message selects the Protobuf message
	// (empty = first message in the file).
	Encode(text, message string) ([]byte, error)
	// Messages lists Protobuf message names (nil for other types).
	Messages() []string
}

type codecEntry struct {
	done  chan struct{}
	codec Codec
	err   error
	at    time.Time
}

// SplitWire parses the Confluent wire format: magic byte 0 and a 4-byte
// big-endian schema id, then the payload.
func SplitWire(b []byte) (id int, payload []byte, ok bool) {
	if len(b) < 5 || b[0] != 0 {
		return 0, nil, false
	}
	return int(binary.BigEndian.Uint32(b[1:5])), b[5:], true
}

// Wire prefixes a payload with the Confluent header.
func Wire(id int, payload []byte) []byte {
	out := make([]byte, 5, 5+len(payload))
	binary.BigEndian.PutUint32(out[1:5], uint32(id))
	return append(out, payload...)
}

func compile(ctx context.Context, c *Client, s *Schema) (Codec, error) {
	refs := map[string]*Schema{}
	if err := c.resolveRefs(ctx, s, refs, 0); err != nil {
		return nil, err
	}
	switch s.Type() {
	case TypeAvro:
		return compileAvro(s, refs)
	case TypeProtobuf:
		return compileProtobuf(ctx, s, refs)
	case TypeJSON:
		return compileJSONSchema(s, refs)
	}
	return nil, fmt.Errorf("unsupported schema type %q", s.SchemaType)
}

// CodecByID returns the compiled codec for a schema id (cached).
func (c *Client) CodecByID(ctx context.Context, id int) (*Schema, Codec, error) {
	s, err := c.SchemaByID(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	c.mu.Lock()
	e, ok := c.codecs[id]
	if ok {
		select {
		case <-e.done:
			if e.err != nil && time.Since(e.at) > negativeTTL {
				ok = false
			}
		default:
		}
	}
	if !ok {
		e = &codecEntry{done: make(chan struct{})}
		c.codecs[id] = e
		c.mu.Unlock()
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		e.codec, e.err = compile(cctx, c, s)
		cancel()
		e.at = time.Now()
		close(e.done)
	} else {
		c.mu.Unlock()
		<-e.done
	}
	return s, e.codec, e.err
}

// Decoded is a deserialized record value.
type Decoded struct {
	Text     string
	Type     string // AVRO, PROTOBUF, JSON
	SchemaID int
	Info     string // Protobuf message name
}

// ErrNotWire is returned for data that is not in the Confluent wire format.
var ErrNotWire = errors.New("not in Schema Registry wire format")

// DecodeWire deserializes Confluent wire-format bytes.
func (c *Client) DecodeWire(ctx context.Context, b []byte) (Decoded, error) {
	id, payload, ok := SplitWire(b)
	if !ok {
		return Decoded{}, ErrNotWire
	}
	s, codec, err := c.CodecByID(ctx, id)
	if err != nil {
		return Decoded{SchemaID: id}, err
	}
	text, info, err := codec.Decode(payload)
	return Decoded{Text: text, Type: s.Type(), SchemaID: id, Info: info}, err
}

// EncodeSubject serializes JSON text with a registered subject version
// ("latest" or a number). It never registers a schema.
func (c *Client) EncodeSubject(ctx context.Context, subject, version, text, message string) ([]byte, *Schema, error) {
	sv, err := c.SubjectVersion(ctx, subject, version)
	if err != nil {
		return nil, nil, err
	}
	_, codec, err := c.CodecByID(ctx, sv.ID)
	if err != nil {
		return nil, nil, err
	}
	payload, err := codec.Encode(text, message)
	if err != nil {
		return nil, nil, err
	}
	return Wire(sv.ID, payload), sv, nil
}

// SubjectMessages lists Protobuf message names of a subject version.
func (c *Client) SubjectMessages(ctx context.Context, subject, version string) (*Schema, []string, error) {
	sv, err := c.SubjectVersion(ctx, subject, version)
	if err != nil {
		return nil, nil, err
	}
	_, codec, err := c.CodecByID(ctx, sv.ID)
	if err != nil {
		return nil, nil, err
	}
	return sv, codec.Messages(), nil
}
