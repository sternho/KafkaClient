package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestReadThrottle(t *testing.T) {
	c, _ := newTestConn(t, false)
	c.Cluster.MaxReadMBps = 1
	ctx := context.Background()
	big := strings.Repeat("x", 100<<10) // 100 KiB
	if _, err := c.Produce(ctx, "orders", ProduceReq{Value: &big, Partition: -1, Count: 25}); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	msgs, done := collect(t, c, "orders", ConsumeReq{Start: StartEarliest, Limit: 1000})
	took := time.Since(start)
	if len(msgs) != 25 || done.Reason != "end" {
		t.Fatalf("got %d msgs, %+v", len(msgs), done)
	}
	// ~2.5 MiB at 1 MiB/s: must take well over a second, not milliseconds.
	if took < 1500*time.Millisecond {
		t.Fatalf("read 2.5 MiB in %v; throttle not applied", took)
	}
	t.Logf("2.5 MiB read in %v at 1 MiB/s", took)
}

func TestSessionLimit(t *testing.T) {
	c, _ := newTestConn(t, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{}, MaxConsumeSessions)
	for i := 0; i < MaxConsumeSessions; i++ {
		go func() {
			_ = c.Consume(ctx, "orders", ConsumeReq{Start: StartLatest}, func(e Event) error {
				if e.Type == "meta" {
					started <- struct{}{}
				}
				return nil
			})
		}()
	}
	for i := 0; i < MaxConsumeSessions; i++ {
		<-started
	}
	err := c.Consume(context.Background(), "orders", ConsumeReq{Start: StartLatest}, func(Event) error { return nil })
	if !errors.Is(err, ErrTooManySessions) {
		t.Fatalf("expected ErrTooManySessions, got %v", err)
	}
	cancel()
	// Slots are released once sessions end.
	deadline := time.Now().Add(5 * time.Second)
	for len(c.slots) > 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if len(c.slots) != 0 {
		t.Fatalf("%d slots still held", len(c.slots))
	}
}

func TestProduceMissingTopicFailsFast(t *testing.T) {
	c, _ := newTestConn(t, false)
	v := "x"
	start := time.Now()
	_, err := c.Produce(context.Background(), "no-such-topic", ProduceReq{Value: &v, Partition: -1})
	if !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("expected ErrTopicNotFound, got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("missing topic should fail fast")
	}
	if _, err := c.GetTopic(context.Background(), "no-such-topic"); !errors.Is(err, ErrTopicNotFound) {
		t.Fatal("topic must not have been auto-created")
	}
}

var testEnv = Env{ClientID: "kafkaclient-ui-0000000000000000"}

func TestSearchNeedsRange(t *testing.T) {
	f := FilterSet{Filters: []Filter{{Field: "value", Value: "x"}}}
	now := time.Now().UnixMilli()
	cases := []struct {
		name string
		r    ConsumeReq
		ok   bool
	}{
		{"browse without filter", ConsumeReq{Start: StartEarliest}, true},
		{"search from earliest", ConsumeReq{Start: StartEarliest, Filters: f}, false},
		{"search lastN", ConsumeReq{Start: StartLastN, Filters: f}, false},
		{"search no start given", ConsumeReq{Filters: f}, false},
		{"search from only", ConsumeReq{Start: StartTimestamp, Timestamp: now - 1000, Filters: f}, false},
		{"search reversed", ConsumeReq{Start: StartTimestamp, Timestamp: now, EndTimestamp: now - 1000, Filters: f}, false},
		{"search range live", ConsumeReq{Start: StartTimestamp, Timestamp: now - 1000, EndTimestamp: now, Live: true, Filters: f}, false},
		{"search range", ConsumeReq{Start: StartTimestamp, Timestamp: now - 1000, EndTimestamp: now, Filters: f}, true},
		{"filter new messages only", ConsumeReq{Start: StartLatest, Filters: f}, true},
	}
	for _, c := range cases {
		if err := c.r.Validate(); (err == nil) != c.ok {
			t.Errorf("%s: err=%v, want ok=%v", c.name, err, c.ok)
		}
	}
	// Consume enforces it too, not only the HTTP handler.
	conn, _ := newTestConn(t, false)
	err := conn.Consume(context.Background(), "orders", ConsumeReq{Start: StartEarliest, Filters: f}, func(Event) error { return nil })
	if !errors.Is(err, ErrRangeRequired) {
		t.Fatalf("Consume without range: %v", err)
	}
}

func TestClientIDIsSent(t *testing.T) {
	c, _ := newTestConn(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	// Join a group with the app's connection options; the broker records
	// the client.id of each member, as it does for quotas and logs.
	g, err := c.NewConsumer(kgo.ConsumerGroup("id-check"), kgo.ConsumeTopics("orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	for ctx.Err() == nil {
		pctx, pcancel := context.WithTimeout(ctx, 300*time.Millisecond)
		g.PollFetches(pctx)
		pcancel()
		d, err := c.GetGroup(ctx, "id-check")
		if err == nil && len(d.MemberList) == 1 {
			if got := d.MemberList[0].ClientID; got != testEnv.ClientID {
				t.Fatalf("broker saw client id %q, want %q", got, testEnv.ClientID)
			}
			return
		}
	}
	t.Fatal("group member never appeared")
}
