// Command fakekafka starts an in-memory Kafka cluster with sample data, for
// trying the UI without a real cluster: go run ./cmd/fakekafka
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	port := flag.Int("port", 19092, "first broker port")
	srAddr := flag.String("registry", "127.0.0.1:18081", "fake Schema Registry address (empty to disable)")
	live := flag.Bool("live", true, "keep producing a message every second to 'orders'")
	flag.Parse()

	c, err := kfake.NewCluster(
		kfake.NumBrokers(3),
		kfake.Ports(*port, *port+1, *port+2),
		kfake.SeedTopics(3, "orders"),
		kfake.SeedTopics(1, "audit-log"),
		kfake.SeedTopics(6, "payments"),
		kfake.SeedTopics(3, "customers-avro", "payments-proto", "events-json"),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer c.Close()
	addrs := c.ListenAddrs()
	fmt.Println("fake Kafka listening on", addrs)

	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...))
	if err != nil {
		panic(err)
	}
	defer cl.Close()
	ctx := context.Background()

	users := []string{"amy", "bob", "chan", "dee", "eli"}
	order := func(i int) *kgo.Record {
		u := users[i%len(users)]
		v := fmt.Sprintf(`{"orderId":%d,"user":{"id":"%s","tier":"%s"},"amount":%.2f,"status":"%s","items":[{"sku":"SKU-%d","qty":%d}]}`,
			i, u, []string{"gold", "silver"}[i%2], rand.Float64()*500, []string{"NEW", "PAID", "SHIPPED", "CANCELLED"}[i%4], i%17, 1+i%3)
		return &kgo.Record{Topic: "orders", Key: []byte("order-" + fmt.Sprint(i)), Value: []byte(v),
			Headers: []kgo.RecordHeader{{Key: "source", Value: []byte([]string{"web", "mobile"}[i%2])}, {Key: "trace-id", Value: []byte(fmt.Sprintf("t-%06d", i))}}}
	}
	var recs []*kgo.Record
	for i := 0; i < 5000; i++ {
		recs = append(recs, order(i))
	}
	for i := 0; i < 200; i++ {
		recs = append(recs, &kgo.Record{Topic: "audit-log", Value: []byte(fmt.Sprintf("user %s logged in from 10.0.0.%d", users[i%5], i%255))})
	}
	for i := 0; i < 300; i++ {
		recs = append(recs, &kgo.Record{Topic: "payments", Key: []byte{byte(i >> 8), byte(i)}, Value: []byte{0, 0, 0, 0, 42, byte(i), 0xff, 0x10}})
	}
	if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		panic(err)
	}

	if *srAddr != "" {
		if err := seedRegistry(ctx, cl, *srAddr); err != nil {
			panic(err)
		}
	}

	// A consumer group that lags behind.
	g, _ := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.ConsumerGroup("order-service"), kgo.ConsumeTopics("orders"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit())
	read := 0
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	for read < 4000 && pctx.Err() == nil {
		f := g.PollRecords(pctx, 500)
		read += f.NumRecords()
		_ = g.CommitUncommittedOffsets(ctx)
	}
	cancel()
	g.Close()
	fmt.Println("seeded: orders=5000, audit-log=200, payments=300, group order-service")

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	tick := time.NewTicker(time.Second)
	for i := 5000; ; i++ {
		select {
		case <-stop:
			return
		case <-tick.C:
			if *live {
				cl.Produce(ctx, order(i), nil)
			}
		}
	}
}
