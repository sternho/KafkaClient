package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/sternho/kafkaclient/internal/config"
)

func TestMurmur2(t *testing.T) {
	// Vectors from Kafka's UtilsTest.testMurmur2.
	cases := map[string]int32{
		"21":                         -973932308,
		"foobar":                     -790332482,
		"a-little-bit-long-string":   -985981536,
		"a-little-bit-longer-string": -1486304829,
		"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8": -58897971,
		"": 275646681,
	}
	for in, want := range cases {
		if got := murmur2([]byte(in)); got != want {
			t.Errorf("murmur2(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestFilters(t *testing.T) {
	key := Decoded{Text: "order-42", Format: FmtString}
	val := Decoded{Text: `{"user":{"id":7,"name":"Amy"},"items":[{"sku":"A1"}]}`, Format: FmtJSON}
	null := Decoded{Null: true}
	hdrs := []HeaderOut{{Key: "source", Value: "web"}}
	cases := []struct {
		name string
		fs   FilterSet
		key  Decoded
		want bool
	}{
		{"no filters", FilterSet{}, key, true},
		{"value contains ci", FilterSet{Filters: []Filter{{Field: "value", Op: "contains", Value: "AMY"}}}, key, true},
		{"value contains cs", FilterSet{Filters: []Filter{{Field: "value", Op: "contains", Value: "AMY", CaseSensitive: true}}}, key, false},
		{"key equals", FilterSet{Filters: []Filter{{Field: "key", Op: "equals", Value: "order-42"}}}, key, true},
		{"key regex", FilterSet{Filters: []Filter{{Field: "key", Op: "regex", Value: `^order-\d+$`}}}, key, true},
		{"not contains", FilterSet{Filters: []Filter{{Field: "value", Op: "notContains", Value: "bob"}}}, key, true},
		{"json equals num", FilterSet{Filters: []Filter{{Field: "value", Op: "jsonEquals", Path: "user.id", Value: "7"}}}, key, true},
		{"json array", FilterSet{Filters: []Filter{{Field: "value", Op: "jsonEquals", Path: "$.items[0].sku", Value: "a1"}}}, key, true},
		{"json missing", FilterSet{Filters: []Filter{{Field: "value", Op: "jsonEquals", Path: "user.age", Value: "7"}}}, key, false},
		{"header", FilterSet{Filters: []Filter{{Field: "header", Header: "source", Op: "equals", Value: "web"}}}, key, true},
		{"header exists", FilterSet{Filters: []Filter{{Field: "header", Header: "trace", Op: "exists"}}}, key, false},
		{"null key not exists", FilterSet{Filters: []Filter{{Field: "key", Op: "notExists"}}}, null, true},
		{"and fails", FilterSet{Filters: []Filter{{Field: "value", Value: "Amy"}, {Field: "value", Value: "Bob"}}}, key, false},
		{"or passes", FilterSet{Mode: "or", Filters: []Filter{{Field: "value", Value: "Amy"}, {Field: "value", Value: "Bob"}}}, key, true},
		{"any field", FilterSet{Filters: []Filter{{Field: "any", Value: "web"}}}, key, true},
	}
	for _, c := range cases {
		m, err := compileFilters(c.fs)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		k := c.key
		cand := candidate{key: &k, value: &val, headers: hdrs}
		if got := m.match(&cand); got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
	if _, err := compileFilters(FilterSet{Filters: []Filter{{Op: "regex", Value: "("}}}); err == nil {
		t.Error("expected invalid regex error")
	}
}

func TestCodec(t *testing.T) {
	for _, f := range []string{FmtString, FmtJSON, FmtHex, FmtBase64, FmtInt32, FmtInt64} {
		in := map[string]string{FmtString: "héllo", FmtJSON: `{"a":1}`, FmtHex: "deadbeef", FmtBase64: "aGk=", FmtInt32: "-5", FmtInt64: "1234567890123"}[f]
		b, err := Encode(&in, f)
		if err != nil {
			t.Fatalf("encode %s: %v", f, err)
		}
		if d := Decode(b, f); d.Text != in || d.Error != "" {
			t.Errorf("%s round trip: got %+v", f, d)
		}
	}
	if d := Decode([]byte{0, 0, 0, 0, 9, 0xff, 0xfe}, FmtAuto); d.SchemaID != 9 || d.Format != FmtHex {
		t.Errorf("confluent detect: %+v", d)
	}
	if d := Decode([]byte(`{"x":1}`), FmtAuto); d.Format != FmtJSON {
		t.Errorf("auto json: %+v", d)
	}
}

func newTestConn(t *testing.T, readOnly bool) (*Conn, *kfake.Cluster) {
	t.Helper()
	fake, err := kfake.NewCluster(kfake.NumBrokers(3), kfake.SeedTopics(3, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fake.Close)
	conn, err := Open(config.Cluster{Name: "t", BootstrapServers: fake.ListenAddrs(), Security: config.SecPlaintext, ReadOnly: readOnly}, testEnv)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	return conn, fake
}

func collect(t *testing.T, c *Conn, topic string, r ConsumeReq) ([]*Message, Event) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var msgs []*Message
	var last Event
	err := c.Consume(ctx, topic, r, func(e Event) error {
		if e.Type == "message" {
			msgs = append(msgs, e.Message)
		}
		if e.Type == "done" {
			last = e
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return msgs, last
}

func TestEndToEnd(t *testing.T) {
	c, _ := newTestConn(t, false)
	ctx := context.Background()

	if res := Test(ctx, c.Cluster, testEnv); !res.OK || res.Brokers != 3 {
		t.Fatalf("test connection: %+v", res)
	}

	// Produce 30 keyed JSON messages with interpolation.
	key := "user-{{i}}"
	val := `{"n":{{i}},"type":"order"}`
	res, err := c.Produce(ctx, "orders", ProduceReq{Key: &key, Value: &val, ValueFormat: FmtJSON, Partition: -1, Count: 30, Interpolate: true,
		Headers: []ProduceHeader{{Key: "src", Value: "test"}}})
	if err != nil || res.Count != 30 {
		t.Fatalf("produce: %v %+v", err, res)
	}
	// Keys must land where the Java partitioner would put them.
	keyed, _ := collect(t, c, "orders", ConsumeReq{Start: StartEarliest, Limit: 1000})
	for _, m := range keyed {
		if want := KeyPartition([]byte(m.Key.Text), 3); int(m.Partition) != want {
			t.Fatalf("key %s on partition %d, want %d", m.Key.Text, m.Partition, want)
		}
	}
	if keyed[0].Value.Text == val {
		t.Fatal("interpolation not applied")
	}
	// Manual partition.
	v2 := "manual"
	if res, err := c.Produce(ctx, "orders", ProduceReq{Value: &v2, Partition: 2}); err != nil || res.Records[0].Partition != 2 {
		t.Fatalf("manual partition: %v %+v", err, res)
	}

	msgs, done := collect(t, c, "orders", ConsumeReq{Start: StartEarliest, Limit: 1000})
	if len(msgs) != 31 || done.Reason != "end" {
		t.Fatalf("earliest: got %d msgs, done=%+v", len(msgs), done)
	}

	from, until := time.Now().Add(-time.Hour).UnixMilli(), time.Now().Add(time.Minute).UnixMilli()
	msgs, _ = collect(t, c, "orders", ConsumeReq{Start: StartTimestamp, Timestamp: from, EndTimestamp: until, Limit: 1000,
		Filters: FilterSet{Filters: []Filter{{Field: "value", Op: "jsonEquals", Path: "n", Value: "17"}}}})
	if len(msgs) != 1 || msgs[0].Key.Text != "user-17" || msgs[0].Headers[0].Value != "test" {
		t.Fatalf("json filter: %+v", msgs)
	}

	msgs, done = collect(t, c, "orders", ConsumeReq{Start: StartTimestamp, Timestamp: from, EndTimestamp: until, Limit: 1000, KeyPartitionHint: true,
		Filters: FilterSet{Filters: []Filter{{Field: "key", Op: "equals", Value: "user-5", CaseSensitive: true}}}})
	if len(msgs) != 1 || done.Scanned >= 31 {
		t.Fatalf("key hint: %d msgs, scanned %d", len(msgs), done.Scanned)
	}

	msgs, done = collect(t, c, "orders", ConsumeReq{Start: StartEarliest, Limit: 5})
	if len(msgs) != 5 || done.Reason != "limit" {
		t.Fatalf("limit: %d %+v", len(msgs), done)
	}

	msgs, _ = collect(t, c, "orders", ConsumeReq{Start: StartLastN, Limit: 2})
	if len(msgs) != 6 {
		t.Fatalf("lastN per partition: got %d", len(msgs))
	}

	// Topic admin.
	if err := c.CreateTopic(ctx, CreateTopicReq{Name: "audit", Partitions: 2, ReplicationFactor: 1, Configs: map[string]string{"retention.ms": "3600000"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.SetPartitions(ctx, "audit", 4); err != nil {
		t.Fatal(err)
	}
	td, err := c.GetTopic(ctx, "orders")
	if err != nil || len(td.Partitions) != 3 || td.Messages != 31 {
		t.Fatalf("get topic: %v %+v", err, td)
	}
	topics, err := c.ListTopics(ctx)
	if err != nil || len(topics) < 2 {
		t.Fatalf("list topics: %v %+v", err, topics)
	}
	if _, err := c.GetTopic(ctx, "nope"); err != ErrTopicNotFound {
		t.Fatalf("missing topic: %v", err)
	}
	ov, err := c.GetOverview(ctx)
	if err != nil || len(ov.Brokers) != 3 {
		t.Fatalf("overview: %v %+v", err, ov)
	}

	// Consumer group: consume and commit, then reset.
	cons, err := c.NewConsumer(kgo.ConsumerGroup("g1"), kgo.ConsumeTopics("orders"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit())
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	for got < 31 && pctx.Err() == nil {
		f := cons.PollFetches(pctx)
		got += f.NumRecords()
	}
	cancel()
	if err := cons.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ResetOffsets(ctx, "g1", ResetOffsetsReq{Strategy: "earliest"}); err != ErrGroupActive {
		t.Fatalf("reset active group: %v", err)
	}
	cons.Close()

	gd, err := c.GetGroup(ctx, "g1")
	if err != nil || gd.TotalLag != 0 {
		t.Fatalf("group: %v %+v", err, gd)
	}
	rows, err := c.ResetOffsets(ctx, "g1", ResetOffsetsReq{Strategy: "shift", Shift: -1, DryRun: true})
	if err != nil || len(rows) != 3 {
		t.Fatalf("dry run: %v %+v", err, rows)
	}
	if _, err := c.ResetOffsets(ctx, "g1", ResetOffsetsReq{Strategy: "earliest"}); err != nil {
		t.Fatal(err)
	}
	gd, _ = c.GetGroup(ctx, "g1")
	if gd.TotalLag != 31 {
		t.Fatalf("lag after reset: %d", gd.TotalLag)
	}
	groups, err := c.ListGroups(ctx)
	if err != nil || len(groups) != 1 || groups[0].TotalLag != 31 {
		t.Fatalf("list groups: %v %+v", err, groups)
	}
	if err := c.DeleteGroup(ctx, "g1"); err != nil {
		t.Fatal(err)
	}

	if err := c.PurgeTopic(ctx, "orders", nil); err != nil {
		t.Fatal(err)
	}
	msgs, _ = collect(t, c, "orders", ConsumeReq{Start: StartEarliest, Limit: 100})
	if len(msgs) != 0 {
		t.Fatalf("after purge: %d", len(msgs))
	}
	if err := c.DeleteTopic(ctx, "audit"); err != nil {
		t.Fatal(err)
	}
}

func TestLiveAndReadOnly(t *testing.T) {
	c, _ := newTestConn(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	got := make(chan *Message, 10)
	go func() {
		_ = c.Consume(ctx, "orders", ConsumeReq{Start: StartLatest, Limit: 10}, func(e Event) error {
			if e.Type == "message" {
				got <- e.Message
			}
			return nil
		})
	}()
	time.Sleep(1500 * time.Millisecond)
	v := "live!"
	if _, err := c.Produce(ctx, "orders", ProduceReq{Value: &v, Partition: -1}); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-got:
		if m.Value.Text != "live!" {
			t.Fatalf("live got %q", m.Value.Text)
		}
	case <-ctx.Done():
		t.Fatal("live message not received")
	}

	ro, _ := newTestConn(t, true)
	if _, err := ro.Produce(ctx, "orders", ProduceReq{Value: &v}); err != ErrReadOnly {
		t.Fatalf("read-only produce: %v", err)
	}
	if err := ro.DeleteTopic(ctx, "orders"); err != ErrReadOnly {
		t.Fatalf("read-only delete: %v", err)
	}
}
