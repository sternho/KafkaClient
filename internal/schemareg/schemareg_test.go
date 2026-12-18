package schemareg

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/hamba/avro/v2"
)

func setup(t *testing.T) (*Fake, *Client) {
	t.Helper()
	f := NewFake()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	c, err := New(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	return f, c
}

const customerAvro = `{"type":"record","name":"Customer","namespace":"com.acme","fields":[
 {"name":"name","type":"string"},
 {"name":"email","type":["null","string"],"default":null}]}`

const orderAvro = `{"type":"record","name":"Order","namespace":"com.acme","fields":[
 {"name":"id","type":"long"},
 {"name":"customer","type":"com.acme.Customer"},
 {"name":"status","type":{"type":"enum","name":"Status","symbols":["NEW","PAID","SHIPPED"]}},
 {"name":"items","type":{"type":"array","items":{"type":"record","name":"Item","fields":[
   {"name":"sku","type":"string"},{"name":"qty","type":"int"},
   {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}}},
 {"name":"tags","type":{"type":"map","values":"string"}},
 {"name":"note","type":["null","string"],"default":null},
 {"name":"amount","type":"double"},
 {"name":"flag","type":"boolean"},
 {"name":"raw","type":"bytes"}]}`

func TestAvroRoundTripWithReference(t *testing.T) {
	f, c := setup(t)
	f.Add("customer-value", Schema{Schema: customerAvro})
	id := f.Add("orders-value", Schema{Schema: orderAvro, References: []Reference{{Name: "com.acme.Customer", Subject: "customer-value", Version: 1}}})
	ctx := context.Background()

	in := `{"id":42,"customer":{"name":"Amy","email":"amy@example.com"},"status":"PAID",
	  "items":[{"sku":"A1","qty":2,"price":"19.99"},{"sku":"B2","qty":1,"price":-0.5}],
	  "tags":{"src":"web"},"amount":39.48,"flag":true,"raw":"AAEC"}`
	wire, sv, err := c.EncodeSubject(ctx, "orders-value", "latest", in, "")
	if err != nil {
		t.Fatal(err)
	}
	if sv.ID != id {
		t.Fatalf("schema id %d, want %d", sv.ID, id)
	}
	d, err := c.DecodeWire(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"id":42,"customer":{"name":"Amy","email":"amy@example.com"},"status":"PAID","items":[{"sku":"A1","qty":2,"price":"19.99"},{"sku":"B2","qty":1,"price":"-0.50"}],"tags":{"src":"web"},"note":null,"amount":39.48,"flag":true,"raw":"AAEC"}`
	if d.Text != want || d.Type != TypeAvro || d.SchemaID != id {
		t.Fatalf("decoded:\n%s\nwant\n%s\n%+v", d.Text, want, d)
	}

	// Cross-check the binary against hamba/avro's own decoder.
	cache := &avro.SchemaCache{}
	if _, err := avro.ParseWithCache(customerAvro, "", cache); err != nil {
		t.Fatal(err)
	}
	hs, err := avro.ParseWithCache(orderAvro, "", cache)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := avro.Unmarshal(hs, wire[5:], &got); err != nil {
		t.Fatalf("hamba cannot read our encoding: %v", err)
	}
	if got["id"] != int64(42) || got["status"] != "PAID" || got["customer"].(map[string]any)["name"] != "Amy" {
		t.Fatalf("hamba decoded %v", got)
	}

	// And the other way: hamba encodes, we decode.
	type item struct {
		Sku   string `avro:"sku"`
		Qty   int    `avro:"qty"`
		Price []byte `avro:"price"`
	}
	_ = item{}
	simple := avro.MustParse(`{"type":"record","name":"S","fields":[{"name":"a","type":"int"},{"name":"b","type":["null","string"]},{"name":"c","type":{"type":"array","items":"long"}}]}`)
	b, err := avro.Marshal(simple, map[string]any{"a": 7, "b": "hi", "c": []int64{1, 2, 3}})
	if err != nil {
		t.Fatal(err)
	}
	text, _, err := (&avroCodec{schema: simple}).Decode(b)
	if err != nil || text != `{"a":7,"b":"hi","c":[1,2,3]}` {
		t.Fatalf("decode hamba output: %s %v", text, err)
	}
}

func TestAvroEncodeErrors(t *testing.T) {
	f, c := setup(t)
	f.Add("customer-value", Schema{Schema: customerAvro})
	ctx := context.Background()
	cases := map[string]string{
		`{"email":"x"}`:            "missing required field \"name\"",
		`{"name":"a","emial":"x"}`: "unknown field(s) emial",
		`{"name":5}`:               "expected a string",
		`not json`:                 "invalid JSON",
	}
	for in, want := range cases {
		_, _, err := c.EncodeSubject(ctx, "customer-value", "1", in, "")
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", in, err, want)
		}
	}
	// Defaults fill missing optional fields; explicit union branch works.
	w, _, err := c.EncodeSubject(ctx, "customer-value", "1", `{"name":"Bo","email":{"string":"b@x"}}`, "")
	if err != nil {
		t.Fatal(err)
	}
	if d, _ := c.DecodeWire(ctx, w); d.Text != `{"name":"Bo","email":"b@x"}` {
		t.Fatalf("got %s", d.Text)
	}
}

const commonProto = `syntax = "proto3";
package acme.common;
message Money { string currency = 1; int64 cents = 2; }`

const orderProto = `syntax = "proto3";
package acme;
import "common.proto";
import "google/protobuf/timestamp.proto";
message Order {
  string id = 1;
  acme.common.Money total = 2;
  repeated Item items = 3;
  google.protobuf.Timestamp created = 4;
  message Item { string sku = 1; int32 qty = 2; }
}
message Refund { string order_id = 1; string reason = 2; }`

func TestProtobufRoundTrip(t *testing.T) {
	f, c := setup(t)
	f.Add("common.proto", Schema{SchemaType: TypeProtobuf, Schema: commonProto})
	f.Add("orders-value", Schema{SchemaType: TypeProtobuf, Schema: orderProto, References: []Reference{{Name: "common.proto", Subject: "common.proto", Version: 1}}})
	ctx := context.Background()

	_, msgs, err := c.SubjectMessages(ctx, "orders-value", "latest")
	if err != nil || strings.Join(msgs, ",") != "acme.Order,acme.Order.Item,acme.Refund" {
		t.Fatalf("messages: %v %v", msgs, err)
	}
	for _, tc := range []struct{ msg, in, wantIdx string }{
		{"", `{"id":"o-1","total":{"currency":"HKD","cents":"1999"},"items":[{"sku":"A","qty":2}],"created":"2026-12-18T01:02:03Z"}`, "\x00"},
		{"acme.Refund", `{"order_id":"o-1","reason":"damaged"}`, "\x02\x02"},
		{"acme.Order.Item", `{"sku":"Z","qty":9}`, "\x04\x00\x00"},
	} {
		wire, _, err := c.EncodeSubject(ctx, "orders-value", "latest", tc.in, tc.msg)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(string(wire[5:]), tc.wantIdx) {
			t.Fatalf("%s: index header %q", tc.msg, wire[5:8])
		}
		d, err := c.DecodeWire(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		var a, b any
		_ = json.Unmarshal([]byte(tc.in), &a)
		_ = json.Unmarshal([]byte(d.Text), &b)
		if ja, _ := json.Marshal(a); string(ja) != mustJSON(b) {
			t.Fatalf("%s: decoded %s", tc.msg, d.Text)
		}
		if strings.Contains(d.Text, ", ") || strings.Contains(d.Text, ": ") {
			t.Fatalf("protobuf JSON not compact: %s", d.Text)
		}
		if tc.msg != "" && d.Info != tc.msg {
			t.Fatalf("info %q", d.Info)
		}
	}
	if _, _, err := c.EncodeSubject(ctx, "orders-value", "latest", `{"nope":1}`, ""); err == nil {
		t.Fatal("expected unknown field error")
	}
}

func mustJSON(v any) string { b, _ := json.Marshal(v); return string(b) }

func TestJSONSchema(t *testing.T) {
	f, c := setup(t)
	f.Add("address", Schema{SchemaType: TypeJSON, Schema: `{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`})
	f.Add("users-value", Schema{SchemaType: TypeJSON, Schema: `{"type":"object","properties":{"name":{"type":"string"},"age":{"type":"integer","minimum":0},"address":{"$ref":"address.json"}},"required":["name"]}`,
		References: []Reference{{Name: "address.json", Subject: "address", Version: 1}}})
	ctx := context.Background()
	wire, _, err := c.EncodeSubject(ctx, "users-value", "latest", `{ "name": "Amy", "age": 30, "address": {"city": "HK"} }`, "")
	if err != nil {
		t.Fatal(err)
	}
	d, err := c.DecodeWire(ctx, wire)
	if err != nil || d.Text != `{"name":"Amy","age":30,"address":{"city":"HK"}}` || d.Type != TypeJSON {
		t.Fatalf("%+v %v", d, err)
	}
	for _, bad := range []string{`{"age":3}`, `{"name":"x","age":-1}`, `{"name":"x","address":{}}`} {
		if _, _, err := c.EncodeSubject(ctx, "users-value", "latest", bad, ""); err == nil {
			t.Errorf("%s: expected validation error", bad)
		}
	}
}

func TestCachingKeepsRegistryLoadLow(t *testing.T) {
	f, c := setup(t)
	id := f.Add("customer-value", Schema{Schema: customerAvro})
	ctx := context.Background()
	wire, _, err := c.EncodeSubject(ctx, "customer-value", "1", `{"name":"x"}`, "")
	if err != nil {
		t.Fatal(err)
	}
	before := f.Requests.Load()
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.DecodeWire(ctx, wire); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if n := f.Requests.Load() - before; n != 0 {
		t.Fatalf("decoding a known id made %d registry requests", n)
	}
	// An unknown id is looked up once, then remembered as missing.
	bad := Wire(id+999, []byte{0})
	before = f.Requests.Load()
	for i := 0; i < 50; i++ {
		if _, err := c.DecodeWire(ctx, bad); !IsNotFound(err) {
			t.Fatalf("expected not found, got %v", err)
		}
	}
	if n := f.Requests.Load() - before; n != 1 {
		t.Fatalf("missing id caused %d requests, want 1", n)
	}
	if _, err := c.DecodeWire(ctx, []byte("plain")); err != ErrNotWire {
		t.Fatal(err)
	}
}

func TestRegistryAdmin(t *testing.T) {
	_, c := setup(t)
	ctx := context.Background()
	id, err := c.Register(ctx, "t-value", Schema{Schema: customerAvro})
	if err != nil || id == 0 {
		t.Fatal(id, err)
	}
	ok, _, err := c.CheckCompatibility(ctx, "t-value", Schema{Schema: `{"type":"string","doc":"INCOMPATIBLE"}`})
	if err != nil || ok {
		t.Fatalf("compat: %v %v", ok, err)
	}
	if lvl, global, err := c.Compatibility(ctx, "t-value"); err != nil || !global || lvl != "BACKWARD" {
		t.Fatal(lvl, global, err)
	}
	if err := c.SetCompatibility(ctx, "t-value", "FULL"); err != nil {
		t.Fatal(err)
	}
	if lvl, global, _ := c.Compatibility(ctx, "t-value"); global || lvl != "FULL" {
		t.Fatal(lvl, global)
	}
	all, ok, err := c.LatestSchemas(ctx)
	if err != nil || !ok || len(all) != 1 || all[0].Subject != "t-value" {
		t.Fatalf("%v %v %v", all, ok, err)
	}
	if err := c.DeleteSubject(ctx, "t-value"); err != nil {
		t.Fatal(err)
	}
	if subs, _ := c.Subjects(ctx); len(subs) != 0 {
		t.Fatal(subs)
	}
}
