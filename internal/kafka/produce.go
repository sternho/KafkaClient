package kafka

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// ProduceHeader is a header to send.
type ProduceHeader struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// ProduceReq describes messages to send.
type ProduceReq struct {
	Key         *string         `json:"key"` // nil = null key
	KeyFormat   string          `json:"keyFormat"`
	Value       *string         `json:"value"` // nil = null value (tombstone)
	ValueFormat string          `json:"valueFormat"`
	Headers     []ProduceHeader `json:"headers"`
	Partition   int32           `json:"partition"` // -1 = let the partitioner choose
	Count       int             `json:"count"`     // number of copies, default 1
	// Interpolate replaces {{i}}, {{uuid}}, {{now}} and {{random}} in the
	// key, value and header values for every copy.
	Interpolate bool `json:"interpolate"`
}

// ProducedRecord is where a record was written.
type ProducedRecord struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
}

// ProduceResult summarizes a produce call.
type ProduceResult struct {
	Count     int              `json:"count"`
	Records   []ProducedRecord `json:"records"` // first 100
	ElapsedMs int64            `json:"elapsedMs"`
}

const maxProduceCount = 10000

func uuid4() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func interpolate(s string, i int) string {
	if !strings.Contains(s, "{{") {
		return s
	}
	n, _ := rand.Int(rand.Reader, big.NewInt(1_000_000))
	return strings.NewReplacer(
		"{{i}}", strconv.Itoa(i),
		"{{uuid}}", uuid4(),
		"{{now}}", strconv.FormatInt(time.Now().UnixMilli(), 10),
		"{{random}}", n.String(),
	).Replace(s)
}

// Produce sends one or more records and waits for acknowledgements.
func (c *Conn) Produce(ctx context.Context, topic string, r ProduceReq) (*ProduceResult, error) {
	if err := c.CheckWritable(); err != nil {
		return nil, err
	}
	if r.Count <= 0 {
		r.Count = 1
	}
	if r.Count > maxProduceCount {
		return nil, fmt.Errorf("count must be at most %d", maxProduceCount)
	}
	// Always check the topic exists, so a typo never waits on metadata
	// retries (the client never auto-creates topics).
	n, err := c.partitionCount(ctx, topic)
	if err != nil {
		return nil, err
	}
	if r.Partition >= 0 {
		if int(r.Partition) >= n {
			return nil, fmt.Errorf("partition %d does not exist (topic has %d)", r.Partition, n)
		}
	}
	rctx := ctx
	if r.Partition >= 0 {
		rctx = WithManualPartition(ctx)
	}
	recs := make([]*kgo.Record, 0, r.Count)
	for i := 0; i < r.Count; i++ {
		sub := func(p *string) *string {
			if p == nil || !r.Interpolate {
				return p
			}
			s := interpolate(*p, i)
			return &s
		}
		key, err := Encode(sub(r.Key), r.KeyFormat)
		if err != nil {
			return nil, fmt.Errorf("key: %w", err)
		}
		val, err := Encode(sub(r.Value), r.ValueFormat)
		if err != nil {
			return nil, fmt.Errorf("value: %w", err)
		}
		rec := &kgo.Record{Topic: topic, Key: key, Value: val, Context: rctx}
		if r.Partition >= 0 {
			rec.Partition = r.Partition
		}
		for _, h := range r.Headers {
			if h.Key == "" {
				continue
			}
			v := h.Value
			if r.Interpolate {
				v = interpolate(v, i)
			}
			rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: h.Key, Value: []byte(v)})
		}
		recs = append(recs, rec)
	}
	start := time.Now()
	pctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	results := c.Client.ProduceSync(pctx, recs...)
	res := &ProduceResult{ElapsedMs: time.Since(start).Milliseconds()}
	var errs []error
	for _, pr := range results {
		if pr.Err != nil {
			errs = append(errs, pr.Err)
			continue
		}
		res.Count++
		if len(res.Records) < 100 {
			res.Records = append(res.Records, ProducedRecord{Partition: pr.Record.Partition, Offset: pr.Record.Offset})
		}
	}
	if len(errs) > 0 {
		return res, fmt.Errorf("%d of %d records failed: %w", len(errs), len(recs), errors.Join(errs[0]))
	}
	return res, nil
}
