package schemareg

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"

	"github.com/hamba/avro/v2"
)

// The Avro codec uses hamba/avro only to parse schemas (including
// references) and does the binary encoding itself, so that values appear
// as plain JSON: unions are unwrapped, record field order is kept, bytes
// are base64 and decimals are decimal strings.

type avroCodec struct{ schema avro.Schema }

func compileAvro(s *Schema, refs map[string]*Schema) (Codec, error) {
	cache := &avro.SchemaCache{}
	parsed := map[string]bool{}
	var parseRefs func(rs []Reference, depth int) error
	parseRefs = func(rs []Reference, depth int) error {
		if depth > 32 {
			return errors.New("avro references nested too deeply")
		}
		for _, r := range rs {
			if parsed[r.Name] {
				continue
			}
			parsed[r.Name] = true
			ref := refs[r.Name]
			if ref == nil {
				return fmt.Errorf("missing reference %s", r.Name)
			}
			if err := parseRefs(ref.References, depth+1); err != nil {
				return err
			}
			if _, err := avro.ParseWithCache(ref.Schema, "", cache); err != nil {
				return fmt.Errorf("reference %s: %w", r.Name, err)
			}
		}
		return nil
	}
	if err := parseRefs(s.References, 0); err != nil {
		return nil, err
	}
	sch, err := avro.ParseWithCache(s.Schema, "", cache)
	if err != nil {
		return nil, fmt.Errorf("parse avro schema: %w", err)
	}
	return &avroCodec{schema: sch}, nil
}

func (c *avroCodec) Messages() []string { return nil }

func (c *avroCodec) Decode(payload []byte) (string, string, error) {
	r := &avroReader{b: payload}
	v, err := r.read(c.schema, 0)
	if err != nil {
		return "", "", err
	}
	if r.off != len(r.b) {
		return "", "", fmt.Errorf("avro: %d trailing bytes (wrong schema?)", len(r.b)-r.off)
	}
	out, err := json.Marshal(v)
	return string(out), "", err
}

func (c *avroCodec) Encode(text, _ string) ([]byte, error) {
	d := json.NewDecoder(strings.NewReader(text))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	var buf bytes.Buffer
	if err := avroWrite(&buf, c.schema, v, "$"); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// ---------- ordered JSON object ----------

type kv struct {
	k string
	v any
}

type orderedObject []kv

func (o orderedObject) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, e := range o {
		if i > 0 {
			b.WriteByte(',')
		}
		k, _ := json.Marshal(e.k)
		b.Write(k)
		b.WriteByte(':')
		v, err := json.Marshal(e.v)
		if err != nil {
			return nil, err
		}
		b.Write(v)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// ---------- decoding ----------

type avroReader struct {
	b   []byte
	off int
}

var errShort = errors.New("avro: data ends unexpectedly (wrong schema?)")

func (r *avroReader) long() (int64, error) {
	v, n := binary.Varint(r.b[r.off:])
	if n <= 0 {
		return 0, errShort
	}
	r.off += n
	return v, nil
}

func (r *avroReader) take(n int64) ([]byte, error) {
	if n < 0 || n > int64(len(r.b)-r.off) {
		return nil, errShort
	}
	out := r.b[r.off : r.off+int(n)]
	r.off += int(n)
	return out, nil
}

func logicalOf(s avro.Schema) avro.LogicalSchema {
	if ls, ok := s.(interface{ Logical() avro.LogicalSchema }); ok {
		return ls.Logical()
	}
	return nil
}

func decimalString(unscaled []byte, scale int) string {
	n := new(big.Int).SetBytes(unscaled)
	if len(unscaled) > 0 && unscaled[0]&0x80 != 0 { // two's complement negative
		n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(len(unscaled)*8)))
	}
	r := new(big.Rat).SetFrac(n, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil))
	return r.FloatString(scale)
}

func (r *avroReader) read(s avro.Schema, depth int) (any, error) {
	if depth > 200 {
		return nil, errors.New("avro: nesting too deep")
	}
	switch s.Type() {
	case avro.Ref:
		return r.read(s.(*avro.RefSchema).Schema(), depth+1)
	case avro.Null:
		return nil, nil
	case avro.Boolean:
		b, err := r.take(1)
		if err != nil {
			return nil, err
		}
		return b[0] != 0, nil
	case avro.Int, avro.Long:
		return r.long()
	case avro.Float:
		b, err := r.take(4)
		if err != nil {
			return nil, err
		}
		return jsonFloat(float64(math.Float32frombits(binary.LittleEndian.Uint32(b)))), nil
	case avro.Double:
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		return jsonFloat(math.Float64frombits(binary.LittleEndian.Uint64(b))), nil
	case avro.String, avro.Bytes:
		n, err := r.long()
		if err != nil {
			return nil, err
		}
		b, err := r.take(n)
		if err != nil {
			return nil, err
		}
		if s.Type() == avro.String {
			return string(b), nil
		}
		if d, ok := logicalOf(s).(*avro.DecimalLogicalSchema); ok {
			return decimalString(b, d.Scale()), nil
		}
		return base64.StdEncoding.EncodeToString(b), nil
	case avro.Fixed:
		fs := s.(*avro.FixedSchema)
		b, err := r.take(int64(fs.Size()))
		if err != nil {
			return nil, err
		}
		if d, ok := fs.Logical().(*avro.DecimalLogicalSchema); ok {
			return decimalString(b, d.Scale()), nil
		}
		return base64.StdEncoding.EncodeToString(b), nil
	case avro.Enum:
		i, err := r.long()
		if err != nil {
			return nil, err
		}
		syms := s.(*avro.EnumSchema).Symbols()
		if i < 0 || int(i) >= len(syms) {
			return nil, fmt.Errorf("avro: enum index %d out of range", i)
		}
		return syms[i], nil
	case avro.Record, avro.Error:
		fields := s.(*avro.RecordSchema).Fields()
		obj := make(orderedObject, 0, len(fields))
		for _, f := range fields {
			v, err := r.read(f.Type(), depth+1)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", f.Name(), err)
			}
			obj = append(obj, kv{f.Name(), v})
		}
		return obj, nil
	case avro.Array:
		items := s.(*avro.ArraySchema).Items()
		out := []any{}
		err := r.blocks(func() error {
			v, err := r.read(items, depth+1)
			out = append(out, v)
			return err
		})
		return out, err
	case avro.Map:
		vals := s.(*avro.MapSchema).Values()
		obj := orderedObject{}
		err := r.blocks(func() error {
			n, err := r.long()
			if err != nil {
				return err
			}
			k, err := r.take(n)
			if err != nil {
				return err
			}
			v, err := r.read(vals, depth+1)
			obj = append(obj, kv{string(k), v})
			return err
		})
		return obj, err
	case avro.Union:
		i, err := r.long()
		if err != nil {
			return nil, err
		}
		types := s.(*avro.UnionSchema).Types()
		if i < 0 || int(i) >= len(types) {
			return nil, fmt.Errorf("avro: union index %d out of range", i)
		}
		return r.read(types[i], depth+1)
	}
	return nil, fmt.Errorf("avro: unsupported type %s", s.Type())
}

func (r *avroReader) blocks(item func() error) error {
	for {
		n, err := r.long()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		if n < 0 {
			n = -n
			if _, err := r.long(); err != nil { // block size in bytes
				return err
			}
		}
		if n > int64(len(r.b)-r.off) { // every item takes at least 0 bytes; guard absurd counts
			if n > 1<<24 {
				return errShort
			}
		}
		for ; n > 0; n-- {
			if err := item(); err != nil {
				return err
			}
		}
	}
}

// jsonFloat keeps NaN/Inf representable in JSON.
func jsonFloat(f float64) any {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return strconv.FormatFloat(f, 'g', -1, 64)
	}
	return f
}

// ---------- encoding ----------

func writeLong(buf *bytes.Buffer, v int64) {
	var tmp [binary.MaxVarintLen64]byte
	buf.Write(tmp[:binary.PutVarint(tmp[:], v)])
}

func toInt64(v any) (int64, bool) {
	switch t := v.(type) {
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i, true
		}
		if f, err := t.Float64(); err == nil && f == math.Trunc(f) {
			return int64(f), true
		}
	case float64:
		if t == math.Trunc(t) {
			return int64(t), true
		}
	case int:
		return int64(t), true
	case int32:
		return int64(t), true
	case int64:
		return t, true
	}
	return 0, false
}

func toFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case json.Number:
		f, err := t.Float64()
		return f, err == nil
	case float64:
		return t, true
	case float32:
		return float64(t), true
	case int:
		return float64(t), true
	case int64:
		return float64(t), true
	case string:
		switch t {
		case "NaN":
			return math.NaN(), true
		case "+Inf", "Infinity":
			return math.Inf(1), true
		case "-Inf", "-Infinity":
			return math.Inf(-1), true
		}
	}
	return 0, false
}

func decimalBytes(v any, scale, size int) ([]byte, error) {
	var s string
	switch t := v.(type) {
	case json.Number:
		s = t.String()
	case string:
		s = t
	case float64:
		s = strconv.FormatFloat(t, 'f', -1, 64)
	default:
		return nil, fmt.Errorf("expected a decimal number, got %T", v)
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil, fmt.Errorf("invalid decimal %q", s)
	}
	r.Mul(r, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)))
	if !r.IsInt() {
		return nil, fmt.Errorf("decimal %s has more than %d decimal places", s, scale)
	}
	n := r.Num()
	// Two's complement big-endian, minimal length (or fixed size).
	nbytes := (n.BitLen() + 8) / 8
	if size > 0 {
		if nbytes > size {
			return nil, fmt.Errorf("decimal %s does not fit in %d bytes", s, size)
		}
		nbytes = size
	}
	out := make([]byte, nbytes)
	if n.Sign() >= 0 {
		n.FillBytes(out)
	} else {
		m := new(big.Int).Add(new(big.Int).Lsh(big.NewInt(1), uint(nbytes*8)), n)
		m.FillBytes(out)
	}
	return out, nil
}

func schemaName(s avro.Schema) (full, short string) {
	if ref, ok := s.(*avro.RefSchema); ok {
		s = ref.Schema()
	}
	if n, ok := s.(avro.NamedSchema); ok {
		return n.FullName(), n.Name()
	}
	t := string(s.Type())
	return t, t
}

func avroWrite(buf *bytes.Buffer, s avro.Schema, v any, path string) error {
	bad := func(want string) error {
		return fmt.Errorf("%s: expected %s, got %s", path, want, describe(v))
	}
	switch s.Type() {
	case avro.Ref:
		return avroWrite(buf, s.(*avro.RefSchema).Schema(), v, path)
	case avro.Null:
		if v != nil {
			return bad("null")
		}
		return nil
	case avro.Boolean:
		b, ok := v.(bool)
		if !ok {
			return bad("true/false")
		}
		if b {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
		return nil
	case avro.Int, avro.Long:
		i, ok := toInt64(v)
		if !ok {
			return bad("an integer")
		}
		if s.Type() == avro.Int && (i < math.MinInt32 || i > math.MaxInt32) {
			return fmt.Errorf("%s: %d does not fit in an Avro int", path, i)
		}
		writeLong(buf, i)
		return nil
	case avro.Float:
		f, ok := toFloat(v)
		if !ok {
			return bad("a number")
		}
		var tmp [4]byte
		binary.LittleEndian.PutUint32(tmp[:], math.Float32bits(float32(f)))
		buf.Write(tmp[:])
		return nil
	case avro.Double:
		f, ok := toFloat(v)
		if !ok {
			return bad("a number")
		}
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], math.Float64bits(f))
		buf.Write(tmp[:])
		return nil
	case avro.String:
		str, ok := v.(string)
		if !ok {
			return bad("a string")
		}
		writeLong(buf, int64(len(str)))
		buf.WriteString(str)
		return nil
	case avro.Bytes:
		var b []byte
		if d, ok := logicalOf(s).(*avro.DecimalLogicalSchema); ok {
			var err error
			if b, err = decimalBytes(v, d.Scale(), 0); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
		} else {
			str, ok := v.(string)
			if !ok {
				return bad("a base64 string")
			}
			var err error
			if b, err = base64.StdEncoding.DecodeString(str); err != nil {
				return fmt.Errorf("%s: bytes must be base64: %w", path, err)
			}
		}
		writeLong(buf, int64(len(b)))
		buf.Write(b)
		return nil
	case avro.Fixed:
		fs := s.(*avro.FixedSchema)
		var b []byte
		var err error
		if d, ok := fs.Logical().(*avro.DecimalLogicalSchema); ok {
			b, err = decimalBytes(v, d.Scale(), fs.Size())
		} else if str, ok := v.(string); ok {
			b, err = base64.StdEncoding.DecodeString(str)
		} else {
			return bad("a base64 string")
		}
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if len(b) != fs.Size() {
			return fmt.Errorf("%s: fixed needs exactly %d bytes, got %d", path, fs.Size(), len(b))
		}
		buf.Write(b)
		return nil
	case avro.Enum:
		str, ok := v.(string)
		if !ok {
			return bad("an enum symbol")
		}
		syms := s.(*avro.EnumSchema).Symbols()
		for i, sym := range syms {
			if sym == str {
				writeLong(buf, int64(i))
				return nil
			}
		}
		return fmt.Errorf("%s: %q is not one of %s", path, str, strings.Join(syms, ", "))
	case avro.Record, avro.Error:
		obj, ok := v.(map[string]any)
		if !ok {
			return bad("an object")
		}
		fields := s.(*avro.RecordSchema).Fields()
		known := map[string]bool{}
		for _, f := range fields {
			known[f.Name()] = true
			fv, present := obj[f.Name()]
			if !present {
				if !f.HasDefault() {
					return fmt.Errorf("%s: missing required field %q", path, f.Name())
				}
				fv = f.Default()
			}
			if err := avroWrite(buf, f.Type(), fv, path+"."+f.Name()); err != nil {
				return err
			}
		}
		var unknown []string
		for k := range obj {
			if !known[k] {
				unknown = append(unknown, k)
			}
		}
		if len(unknown) > 0 {
			sort.Strings(unknown)
			return fmt.Errorf("%s: unknown field(s) %s", path, strings.Join(unknown, ", "))
		}
		return nil
	case avro.Array:
		arr, ok := v.([]any)
		if !ok {
			return bad("an array")
		}
		if len(arr) > 0 {
			writeLong(buf, int64(len(arr)))
			items := s.(*avro.ArraySchema).Items()
			for i, it := range arr {
				if err := avroWrite(buf, items, it, fmt.Sprintf("%s[%d]", path, i)); err != nil {
					return err
				}
			}
		}
		writeLong(buf, 0)
		return nil
	case avro.Map:
		obj, ok := v.(map[string]any)
		if !ok {
			return bad("an object")
		}
		if len(obj) > 0 {
			keys := make([]string, 0, len(obj))
			for k := range obj {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			writeLong(buf, int64(len(keys)))
			vals := s.(*avro.MapSchema).Values()
			for _, k := range keys {
				writeLong(buf, int64(len(k)))
				buf.WriteString(k)
				if err := avroWrite(buf, vals, obj[k], path+"."+k); err != nil {
					return err
				}
			}
		}
		writeLong(buf, 0)
		return nil
	case avro.Union:
		types := s.(*avro.UnionSchema).Types()
		// Avro JSON style {"branch": value} picks a branch explicitly.
		if obj, ok := v.(map[string]any); ok && len(obj) == 1 {
			for k, inner := range obj {
				for i, t := range types {
					if full, short := schemaName(t); k == full || k == short {
						writeLong(buf, int64(i))
						return avroWrite(buf, t, inner, path)
					}
				}
			}
		}
		// Otherwise the first branch that accepts the value.
		var errs []string
		for i, t := range types {
			var tmp bytes.Buffer
			if err := avroWrite(&tmp, t, v, path); err == nil {
				writeLong(buf, int64(i))
				buf.Write(tmp.Bytes())
				return nil
			} else {
				errs = append(errs, err.Error())
			}
		}
		return fmt.Errorf("%s: value matches no branch of the union (%s)", path, strings.Join(errs, "; "))
	}
	return fmt.Errorf("%s: unsupported avro type %s", path, s.Type())
}

func describe(v any) string {
	switch t := v.(type) {
	case nil:
		return "null"
	case bool:
		return "a boolean"
	case json.Number, float64, int, int64:
		return "a number"
	case string:
		return fmt.Sprintf("string %q", t)
	case []any:
		return "an array"
	case map[string]any:
		return "an object"
	}
	return fmt.Sprintf("%T", v)
}
