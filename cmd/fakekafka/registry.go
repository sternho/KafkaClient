package main

import (
	"context"
	"fmt"
	"net"
	"net/http"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/sternho/kafkaclient/internal/schemareg"
)

// seedRegistry starts an in-memory Schema Registry and produces Avro,
// Protobuf and JSON Schema messages in the Confluent wire format.
func seedRegistry(ctx context.Context, cl *kgo.Client, addr string) error {
	reg := schemareg.NewFake()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	go func() { _ = http.Serve(ln, reg) }()
	url := "http://" + ln.Addr().String()
	fmt.Println("fake Schema Registry on", url)

	reg.Add("address", schemareg.Schema{Schema: `{"type":"record","name":"Address","namespace":"com.acme","fields":[{"name":"city","type":"string"},{"name":"country","type":"string","default":"HK"}]}`})
	reg.Add("customers-avro-value", schemareg.Schema{Schema: `{"type":"record","name":"Customer","namespace":"com.acme","fields":[
		{"name":"id","type":"long"},{"name":"name","type":"string"},
		{"name":"email","type":["null","string"],"default":null},
		{"name":"tier","type":{"type":"enum","name":"Tier","symbols":["BRONZE","SILVER","GOLD"]}},
		{"name":"balance","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":2}},
		{"name":"address","type":"com.acme.Address"}]}`,
		References: []schemareg.Reference{{Name: "com.acme.Address", Subject: "address", Version: 1}}})
	// A second version so the UI can show a diff.
	reg.Add("customers-avro-value", schemareg.Schema{Schema: `{"type":"record","name":"Customer","namespace":"com.acme","fields":[
		{"name":"id","type":"long"},{"name":"name","type":"string"},
		{"name":"email","type":["null","string"],"default":null},
		{"name":"tier","type":{"type":"enum","name":"Tier","symbols":["BRONZE","SILVER","GOLD"]}},
		{"name":"balance","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":2}},
		{"name":"address","type":"com.acme.Address"},
		{"name":"vip","type":"boolean","default":false}]}`,
		References: []schemareg.Reference{{Name: "com.acme.Address", Subject: "address", Version: 1}}})
	reg.Add("payments-proto-value", schemareg.Schema{SchemaType: schemareg.TypeProtobuf, Schema: `syntax = "proto3";
package acme.payments;
message Payment {
  string id = 1;
  string order_id = 2;
  int64 amount_cents = 3;
  string currency = 4;
  Status status = 5;
  enum Status { PENDING = 0; SETTLED = 1; FAILED = 2; }
}
message Refund { string payment_id = 1; string reason = 2; }`})
	reg.Add("events-json-value", schemareg.Schema{SchemaType: schemareg.TypeJSON, Schema: `{"type":"object","properties":{"event":{"type":"string"},"userId":{"type":"string"},"at":{"type":"integer"}},"required":["event","userId"]}`})

	sr, err := schemareg.New(schemareg.Config{URL: url})
	if err != nil {
		return err
	}
	var recs []*kgo.Record
	add := func(topic, subject, key, text, msg string) error {
		b, _, err := sr.EncodeSubject(ctx, subject, "latest", text, msg)
		if err != nil {
			return fmt.Errorf("%s: %w", subject, err)
		}
		recs = append(recs, &kgo.Record{Topic: topic, Key: []byte(key), Value: b})
		return nil
	}
	names := []string{"Amy", "Bob", "Chan", "Dee", "Eli"}
	tiers := []string{"BRONZE", "SILVER", "GOLD"}
	for i := 0; i < 60; i++ {
		email := "null"
		if i%3 != 0 {
			email = fmt.Sprintf(`"%s%d@example.com"`, names[i%5], i)
		}
		if err := add("customers-avro", "customers-avro-value", fmt.Sprintf("c-%d", i),
			fmt.Sprintf(`{"id":%d,"name":"%s","email":%s,"tier":"%s","balance":"%d.%02d","address":{"city":"%s"},"vip":%t}`,
				i, names[i%5], email, tiers[i%3], i*37, i%100, []string{"Hong Kong", "Kowloon", "Taipei"}[i%3], i%7 == 0), ""); err != nil {
			return err
		}
		if err := add("payments-proto", "payments-proto-value", fmt.Sprintf("p-%d", i),
			fmt.Sprintf(`{"id":"p-%d","order_id":"order-%d","amount_cents":"%d","currency":"HKD","status":"%s"}`, i, i, 1000+i*7, []string{"PENDING", "SETTLED", "FAILED"}[i%3]), ""); err != nil {
			return err
		}
		if i%10 == 0 {
			if err := add("payments-proto", "payments-proto-value", fmt.Sprintf("p-%d", i), fmt.Sprintf(`{"payment_id":"p-%d","reason":"customer request"}`, i), "acme.payments.Refund"); err != nil {
				return err
			}
		}
		if err := add("events-json", "events-json-value", fmt.Sprintf("u-%d", i%5),
			fmt.Sprintf(`{"event":"%s","userId":"u-%d","at":%d}`, []string{"login", "view", "purchase"}[i%3], i%5, 1700000000000+int64(i)*1000), ""); err != nil {
			return err
		}
	}
	return cl.ProduceSync(ctx, recs...).FirstErr()
}
