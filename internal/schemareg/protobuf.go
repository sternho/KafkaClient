package schemareg

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/bufbuild/protocompile"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

const mainProtoFile = "__kafkaclient_main__.proto"

type protoCodec struct {
	file protoreflect.FileDescriptor
}

func compileProtobuf(ctx context.Context, s *Schema, refs map[string]*Schema) (Codec, error) {
	files := map[string]string{mainProtoFile: s.Schema}
	for name, r := range refs {
		files[name] = r.Schema
	}
	comp := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			Accessor: protocompile.SourceAccessorFromMap(files),
		}),
	}
	fds, err := comp.Compile(ctx, mainProtoFile)
	if err != nil {
		return nil, fmt.Errorf("parse protobuf schema: %w", err)
	}
	return &protoCodec{file: fds[0]}, nil
}

func (c *protoCodec) Messages() []string {
	var out []string
	var walk func(ms protoreflect.MessageDescriptors)
	walk = func(ms protoreflect.MessageDescriptors) {
		for i := 0; i < ms.Len(); i++ {
			m := ms.Get(i)
			if m.IsMapEntry() {
				continue
			}
			out = append(out, string(m.FullName()))
			walk(m.Messages())
		}
	}
	walk(c.file.Messages())
	return out
}

// readIndexes parses the Confluent message-index list (zigzag varints:
// count, then indexes; a count of 0 means [0]).
func readIndexes(b []byte) ([]int, []byte, error) {
	n, k := binary.Varint(b)
	if k <= 0 || n < 0 || n > 64 {
		return nil, nil, errors.New("protobuf: invalid message index header")
	}
	b = b[k:]
	if n == 0 {
		return []int{0}, b, nil
	}
	idx := make([]int, n)
	for i := range idx {
		v, k := binary.Varint(b)
		if k <= 0 || v < 0 {
			return nil, nil, errors.New("protobuf: invalid message index")
		}
		idx[i] = int(v)
		b = b[k:]
	}
	return idx, b, nil
}

func (c *protoCodec) Decode(payload []byte) (string, string, error) {
	idx, rest, err := readIndexes(payload)
	if err != nil {
		return "", "", err
	}
	msgs := c.file.Messages()
	var md protoreflect.MessageDescriptor
	for i, x := range idx {
		if x >= msgs.Len() {
			return "", "", fmt.Errorf("protobuf: message index %v not in schema", idx)
		}
		md = msgs.Get(x)
		if i < len(idx)-1 {
			msgs = md.Messages()
		}
	}
	m := dynamicpb.NewMessage(md)
	if err := proto.Unmarshal(rest, m); err != nil {
		return "", string(md.FullName()), fmt.Errorf("protobuf: %w", err)
	}
	out, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(m)
	if err != nil {
		return "", string(md.FullName()), err
	}
	// protojson deliberately randomizes whitespace; compact it so the text
	// is stable for display and for "equals" filters.
	var buf bytes.Buffer
	if err := json.Compact(&buf, out); err != nil {
		return "", string(md.FullName()), err
	}
	return buf.String(), string(md.FullName()), nil
}

func (c *protoCodec) find(name string) (protoreflect.MessageDescriptor, error) {
	if name == "" {
		if c.file.Messages().Len() == 0 {
			return nil, errors.New("protobuf schema has no messages")
		}
		return c.file.Messages().Get(0), nil
	}
	var found protoreflect.MessageDescriptor
	var walk func(ms protoreflect.MessageDescriptors)
	walk = func(ms protoreflect.MessageDescriptors) {
		for i := 0; i < ms.Len() && found == nil; i++ {
			m := ms.Get(i)
			if string(m.FullName()) == name || string(m.Name()) == name {
				found = m
				return
			}
			walk(m.Messages())
		}
	}
	walk(c.file.Messages())
	if found == nil {
		return nil, fmt.Errorf("message %q not found in schema", name)
	}
	return found, nil
}

func (c *protoCodec) Encode(text, message string) ([]byte, error) {
	md, err := c.find(message)
	if err != nil {
		return nil, err
	}
	m := dynamicpb.NewMessage(md)
	if err := (protojson.UnmarshalOptions{}).Unmarshal([]byte(text), m); err != nil {
		return nil, fmt.Errorf("JSON does not match %s: %w", md.FullName(), err)
	}
	body, err := proto.Marshal(m)
	if err != nil {
		return nil, err
	}
	// Message index path from the file down to md.
	var path []int
	for d := protoreflect.Descriptor(md); ; {
		path = append([]int{d.Index()}, path...)
		p := d.Parent()
		if _, ok := p.(protoreflect.MessageDescriptor); !ok {
			break
		}
		d = p
	}
	var out []byte
	if len(path) == 1 && path[0] == 0 {
		out = binary.AppendVarint(out, 0)
	} else {
		out = binary.AppendVarint(out, int64(len(path)))
		for _, x := range path {
			out = binary.AppendVarint(out, int64(x))
		}
	}
	return append(out, body...), nil
}
