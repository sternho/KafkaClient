package kafka

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/sternho/kafkaclient/internal/config"
	"github.com/sternho/kafkaclient/internal/schemareg"
)

const orderSchema = `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"user","type":"string"},{"name":"note","type":["null","string"],"default":null}]}`

func TestSchemaRegistryProduceConsume(t *testing.T) {
	fake, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Close()
	reg := schemareg.NewFake()
	srv := httptest.NewServer(reg)
	defer srv.Close()
	reg.Add("orders-value", schemareg.Schema{Schema: orderSchema})

	c, err := Open(config.Cluster{Name: "sr", BootstrapServers: fake.ListenAddrs(), Security: config.SecPlaintext,
		SchemaRegistry: config.SchemaRegistry{URL: srv.URL}}, testEnv)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()

	before := reg.Requests.Load()
	val := `{"id":{{i}},"user":"u{{i}}"}`
	key := "k{{i}}"
	res, err := c.Produce(ctx, "orders", ProduceReq{Key: &key, Value: &val, ValueFormat: FmtSchema,
		ValueSchema: &SchemaRef{Subject: "orders-value"}, Partition: -1, Count: 500, Interpolate: true})
	if err != nil || res.Count != 500 {
		t.Fatalf("produce: %v %+v", err, res)
	}
	if n := reg.Requests.Load() - before; n > 4 {
		t.Fatalf("producing 500 records made %d registry requests", n)
	}

	now := time.Now()
	msgs, _ := collect(t, c, "orders", ConsumeReq{Start: StartTimestamp, Timestamp: now.Add(-time.Hour).UnixMilli(), EndTimestamp: now.Add(time.Minute).UnixMilli(), Limit: 1000,
		Filters: FilterSet{Filters: []Filter{{Field: "value", Op: "jsonEquals", Path: "user", Value: "u42"}}}})
	if len(msgs) != 1 {
		t.Fatalf("got %d messages", len(msgs))
	}
	v := msgs[0].Value
	if v.Text != `{"id":42,"user":"u42","note":null}` || v.SchemaType != "AVRO" || v.SchemaID != 1 || v.Format != FmtJSON {
		t.Fatalf("decoded value: %+v", v)
	}
	if n := reg.Requests.Load() - before; n > 5 {
		t.Fatalf("produce+consume made %d registry requests", n)
	}

	// Unknown schema id: shown as hex with an error, not a failure.
	if d := c.decode(ctx, schemareg.Wire(999, []byte{1, 2}), FmtAuto); d.Format != FmtHex || d.SchemaID != 999 || d.Error == "" {
		t.Fatalf("unknown id: %+v", d)
	}
	// An 8-byte big-endian int64 key starting with zero bytes (id 0) is
	// not mistaken for wire format.
	if d := c.decode(ctx, []byte{0, 0, 0, 0, 0, 0, 0, 7}, FmtInt64); d.Text != "7" {
		t.Fatalf("int64 key: %+v", d)
	}
	if _, err := c.Produce(ctx, "orders", ProduceReq{Value: &val, ValueFormat: FmtSchema, ValueSchema: &SchemaRef{Subject: "missing"}, Partition: -1}); !schemareg.IsNotFound(err) {
		t.Fatalf("missing subject: %v", err)
	}
}

func TestACLsWithSASL(t *testing.T) {
	fake, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"),
		kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-256", "admin", "s3cret"), kfake.EnableACLs())
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Close()
	cl := config.Cluster{Name: "acl", BootstrapServers: fake.ListenAddrs(), Security: config.SecSASLPlaintext,
		SASL: config.SASL{Mechanism: config.MechScramSHA256, Username: "admin", Password: "s3cret"}}
	if res := Test(context.Background(), cl, testEnv); !res.OK {
		t.Fatalf("SCRAM login: %+v", res)
	}
	bad := cl
	bad.SASL.Password = "wrong"
	if res := Test(context.Background(), bad, testEnv); res.OK {
		t.Fatal("wrong password accepted")
	}
	c, err := Open(cl, testEnv)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	a := ACL{ResourceType: "TOPIC", ResourceName: "orders", PatternType: "LITERAL", Principal: "User:bob", Host: "*", Operation: "READ", Permission: "ALLOW"}
	if err := c.CreateACL(ctx, a); err != nil {
		t.Fatal(err)
	}
	b := a
	b.ResourceType, b.ResourceName, b.PatternType, b.Operation = "GROUP", "app-", "PREFIXED", "READ"
	if err := c.CreateACL(ctx, b); err != nil {
		t.Fatal(err)
	}
	acls, err := c.ListACLs(ctx)
	if err != nil || len(acls) != 2 {
		t.Fatalf("list: %v %+v", err, acls)
	}
	if acls[0] != b || acls[1] != a {
		t.Fatalf("acls: %+v", acls)
	}
	n, err := c.DeleteACL(ctx, a)
	if err != nil || n != 1 {
		t.Fatalf("delete: %d %v", n, err)
	}
	if acls, _ := c.ListACLs(ctx); len(acls) != 1 {
		t.Fatalf("after delete: %+v", acls)
	}
	if err := c.CreateACL(ctx, ACL{ResourceType: "TOPIC", ResourceName: "x", Principal: "bob", Host: "*", Operation: "READ", Permission: "ALLOW"}); err == nil {
		t.Fatal("expected principal format error")
	}
}

func TestNoAuthorizerAndBrokerConfigs(t *testing.T) {
	c, _ := newTestConn(t, false)
	if _, err := c.ListACLs(context.Background()); !errors.Is(err, ErrNoAuthorizer) {
		t.Fatalf("expected ErrNoAuthorizer, got %v", err)
	}
	cfg, err := c.BrokerConfigs(context.Background(), 0)
	if err != nil || len(cfg) == 0 {
		t.Fatalf("broker configs: %v %d", err, len(cfg))
	}
	ro, _ := newTestConn(t, true)
	if err := ro.CreateACL(context.Background(), ACL{}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("read-only ACL create: %v", err)
	}
}

func TestOAuthClientCredentialsCachesToken(t *testing.T) {
	var calls atomic.Int32
	idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = r.ParseForm()
		if r.Form.Get("grant_type") != "client_credentials" {
			http.Error(w, "bad grant", 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"tok-123","token_type":"Bearer","expires_in":3600}`))
	}))
	defer idp.Close()
	m := oauthMechanism(config.OAuth{Mode: "clientCredentials", TokenURL: idp.URL, ClientID: "app", ClientSecret: "sec",
		Extensions: map[string]string{"logicalCluster": "lkc-1"}})
	for i := 0; i < 5; i++ {
		_, msg, err := m.Authenticate(context.Background(), "broker:9092")
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(msg), "auth=Bearer tok-123") || !strings.Contains(string(msg), "logicalCluster=lkc-1") {
			t.Fatalf("message %q", msg)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("token endpoint called %d times for 5 connections", calls.Load())
	}
	static := oauthMechanism(config.OAuth{Mode: "static", Token: "abc"})
	if _, msg, _ := static.Authenticate(context.Background(), "b"); !strings.Contains(string(msg), "auth=Bearer abc") {
		t.Fatalf("static: %q", msg)
	}
}

func TestAWSStaticCredentials(t *testing.T) {
	m, err := awsMechanism(config.AWS{Mode: "static", AccessKeyID: "AKIAEXAMPLE", SecretAccessKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	_, msg, err := m.Authenticate(context.Background(), "b-1.msk.kafka.ap-east-1.amazonaws.com:9098")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(msg), "AKIAEXAMPLE") || strings.Contains(string(msg), "secret\"") {
		t.Fatalf("message %s", msg)
	}
	if m.Name() != "AWS_MSK_IAM" {
		t.Fatal(m.Name())
	}
}
