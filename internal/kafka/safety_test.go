package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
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
