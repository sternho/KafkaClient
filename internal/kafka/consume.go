package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Start positions for consuming.
const (
	StartEarliest  = "earliest"  // from the beginning
	StartLatest    = "latest"    // only new messages (always live)
	StartLastN     = "lastN"     // the last Limit messages of each partition
	StartOffset    = "offset"    // from Offset in each partition
	StartTimestamp = "timestamp" // from the first message at or after Timestamp
)

// ConsumeReq describes a browse / search session.
type ConsumeReq struct {
	Start        string    `json:"start"`
	Offset       int64     `json:"offset"`
	Timestamp    int64     `json:"timestamp"`    // unix millis, for StartTimestamp
	EndTimestamp int64     `json:"endTimestamp"` // unix millis; 0 = no end
	Partitions   []int32   `json:"partitions"`   // empty = all
	Limit        int       `json:"limit"`        // max matching messages returned
	MaxScan      int64     `json:"maxScan"`      // stop after scanning this many records; 0 = no limit
	Live         bool      `json:"live"`         // keep waiting for new messages
	KeyFormat    string    `json:"keyFormat"`
	ValueFormat  string    `json:"valueFormat"`
	Filters      FilterSet `json:"filters"`
	// KeyPartitionHint: when a filter is "key equals X" (case-sensitive),
	// only scan the partition the Java default partitioner maps X to.
	KeyPartitionHint bool `json:"keyPartitionHint"`
}

// ErrRangeRequired is returned for a search without a date/time range.
var ErrRangeRequired = errors.New("searching with filters needs a date/time range: set both From and Until")

// Validate checks a request before any broker is contacted. A search (any
// filter) must read a bounded date/time range, so it can never scan a whole
// topic. Filtering only new messages (live, start=latest) reads no history
// and needs no range.
func (r *ConsumeReq) Validate() error {
	if _, err := compileFilters(r.Filters); err != nil {
		return err
	}
	if len(r.Filters.Filters) == 0 || r.Start == StartLatest {
		return nil
	}
	if r.Start != StartTimestamp || r.Timestamp <= 0 || r.EndTimestamp <= 0 {
		return ErrRangeRequired
	}
	if r.EndTimestamp <= r.Timestamp {
		return errors.New("the Until time must be after the From time")
	}
	if r.Live {
		return errors.New("a search over a date/time range cannot be live; use \"New messages only\" to filter live messages")
	}
	return nil
}

// HeaderOut is a decoded record header.
type HeaderOut struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Message is a record sent to the UI.
type Message struct {
	Partition int32       `json:"partition"`
	Offset    int64       `json:"offset"`
	Timestamp int64       `json:"timestamp"`
	Key       Decoded     `json:"key"`
	Value     Decoded     `json:"value"`
	Headers   []HeaderOut `json:"headers"`
	Size      int         `json:"size"`
}

// PartitionRange is the planned scan of one partition.
type PartitionRange struct {
	Partition int32 `json:"partition"`
	Start     int64 `json:"start"` // first offset to read
	End       int64 `json:"end"`   // high watermark when the scan began
	Low       int64 `json:"low"`   // log start offset
}

// Event is one line of the consume stream.
type Event struct {
	Type       string           `json:"type"` // meta, message, progress, done, error
	Message    *Message         `json:"message,omitempty"`
	Partitions []PartitionRange `json:"partitions,omitempty"`
	Scanned    int64            `json:"scanned"`
	Matched    int64            `json:"matched"`
	Reason     string           `json:"reason,omitempty"`
	Error      string           `json:"error,omitempty"`
	ElapsedMs  int64            `json:"elapsedMs"`
}

const (
	maxLimit     = 100000
	idleTimeout  = 3 * time.Second
	progressTick = 400 * time.Millisecond
	// maxSession stops any browse/search (including live tail) after this
	// long, so a forgotten browser tab cannot keep reading forever.
	maxSession = 30 * time.Minute
)

func (c *Conn) planRanges(ctx context.Context, topic string, r *ConsumeReq, m *matcher) ([]PartitionRange, error) {
	n, err := c.partitionCount(ctx, topic)
	if err != nil {
		return nil, err
	}
	parts := r.Partitions
	if len(parts) == 0 {
		for p := 0; p < n; p++ {
			parts = append(parts, int32(p))
		}
	}
	if r.KeyPartitionHint {
		if k, ok := m.exactKey(); ok {
			parts = []int32{int32(KeyPartition([]byte(k), n))}
		}
	}
	starts, err := c.Admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	ends, err := c.Admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	var at kadm.ListedOffsets
	if r.Start == StartTimestamp {
		if at, err = c.Admin.ListOffsetsAfterMilli(ctx, r.Timestamp, topic); err != nil {
			return nil, err
		}
	}
	var out []PartitionRange
	for _, p := range parts {
		if p < 0 || int(p) >= n {
			return nil, fmt.Errorf("partition %d does not exist (topic has %d)", p, n)
		}
		st, ok1 := starts.Lookup(topic, p)
		en, ok2 := ends.Lookup(topic, p)
		if !ok1 || !ok2 {
			return nil, fmt.Errorf("partition %d: offsets unavailable", p)
		}
		if err := errors.Join(st.Err, en.Err); err != nil {
			return nil, fmt.Errorf("partition %d: %w", p, err)
		}
		pr := PartitionRange{Partition: p, Low: st.Offset, End: en.Offset}
		switch r.Start {
		case StartEarliest:
			pr.Start = st.Offset
		case StartLatest:
			pr.Start = en.Offset
		case StartLastN:
			pr.Start = max(st.Offset, en.Offset-int64(r.Limit))
		case StartOffset:
			pr.Start = max(st.Offset, min(r.Offset, en.Offset))
		case StartTimestamp:
			t, ok := at.Lookup(topic, p)
			if !ok || t.Err != nil || t.Offset < 0 {
				pr.Start = en.Offset
			} else {
				pr.Start = max(st.Offset, min(t.Offset, en.Offset))
			}
		default:
			return nil, fmt.Errorf("unknown start %q", r.Start)
		}
		out = append(out, pr)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Partition < out[j].Partition })
	return out, nil
}

// Consume reads messages from a topic and calls emit for every event.
// It returns when the scan completes, the limit is reached, emit fails, or
// ctx is cancelled (e.g. the browser stops the stream).
func (c *Conn) Consume(ctx context.Context, topic string, r ConsumeReq, emit func(Event) error) error {
	began := time.Now()
	if r.Limit <= 0 {
		r.Limit = 100
	}
	r.Limit = min(r.Limit, maxLimit)
	if r.Start == "" {
		r.Start = StartLastN
	}
	if r.Start == StartLatest {
		r.Live = true
	}
	if err := r.Validate(); err != nil {
		return err
	}
	m, err := compileFilters(r.Filters)
	if err != nil {
		return err
	}
	release, err := c.acquireSession()
	if err != nil {
		return err
	}
	defer release()
	reqCtx := ctx
	ctx, cancelSession := context.WithTimeout(reqCtx, maxSession)
	defer cancelSession()
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	ranges, err := c.planRanges(pctx, topic, &r, m)
	cancel()
	if err != nil {
		return err
	}
	if r.Start == StartLastN {
		// "Last N per partition": allow N messages from every partition.
		r.Limit = min(r.Limit*len(ranges), maxLimit)
	}
	if err := emit(Event{Type: "meta", Partitions: ranges}); err != nil {
		return err
	}

	offsets := map[int32]kgo.Offset{}
	end := map[int32]int64{}
	pending := 0
	for _, pr := range ranges {
		offsets[pr.Partition] = kgo.NewOffset().At(pr.Start)
		end[pr.Partition] = pr.End
		if pr.Start < pr.End {
			pending++
		} else {
			end[pr.Partition] = -1 // nothing to read
		}
	}
	var scanned, matched int64
	done := func(reason string) error {
		return emit(Event{Type: "done", Reason: reason, Scanned: scanned, Matched: matched, ElapsedMs: time.Since(began).Milliseconds()})
	}
	if pending == 0 && !r.Live {
		return done("end")
	}

	// Broker-friendly consumer: no consumer group (no rebalances, no offset
	// commits), small fetches, no incremental fetch session (no slot in the
	// broker's fetch session cache), and reads throttled below.
	// Each fetch holds at most half a second of the allowed rate, so even the
	// first fetch is not a large burst.
	rate := c.Cluster.ReadBytesPerSec()
	fetchMax := int32(min(max(rate/2, 64<<10), 4<<20))
	cl, err := c.NewConsumer(
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}),
		kgo.FetchMaxWait(500*time.Millisecond),
		kgo.FetchMaxBytes(fetchMax),
		kgo.FetchMaxPartitionBytes(min(fetchMax, 1<<20)),
		kgo.DisableFetchSessions(),
		kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
	)
	if err != nil {
		return err
	}
	defer cl.Close()

	lastProgress := time.Now()
	lastRecord := time.Now()
	// Throttle: franz-go keeps at most one buffered fetch per broker and only
	// fetches again once it is polled, so pausing here pauses broker reads.
	var readBytes float64
	readStart := time.Now()
	for {
		if ctx.Err() != nil && reqCtx.Err() == nil {
			return done("timeout") // session limit reached, browser still connected
		}
		if ctx.Err() != nil {
			return nil
		}
		if ahead := time.Duration((readBytes/rate - time.Since(readStart).Seconds()) * float64(time.Second)); ahead > 0 {
			select {
			case <-time.After(ahead):
			case <-ctx.Done():
				continue
			}
		}
		fctx, fcancel := context.WithTimeout(ctx, time.Second)
		fetches := cl.PollFetches(fctx)
		fcancel()
		if ctx.Err() != nil {
			continue // handled at the top of the loop
		}
		var fetchErr error
		fetches.EachError(func(_ string, _ int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				fetchErr = err
			}
		})
		if fetchErr != nil {
			return fetchErr
		}

		stop := ""
		got := false
		fetches.EachRecord(func(rec *kgo.Record) {
			readBytes += float64(recordSize(rec))
			if stop != "" {
				return
			}
			got = true
			e := end[rec.Partition]
			if !r.Live && (e < 0 || rec.Offset >= e) {
				return // past the end snapshot
			}
			scanned++
			if !r.Live && rec.Offset >= e-1 {
				end[rec.Partition] = -1
				pending--
			}
			if r.EndTimestamp > 0 && rec.Timestamp.UnixMilli() > r.EndTimestamp {
				if !r.Live && end[rec.Partition] >= 0 {
					end[rec.Partition] = -1
					pending--
				}
				return
			}
			msg := c.toMessage(ctx, rec, r.KeyFormat, r.ValueFormat)
			cand := candidate{key: &msg.Key, value: &msg.Value, headers: msg.Headers}
			if m.match(&cand) {
				matched++
				if err := emit(Event{Type: "message", Message: msg}); err != nil {
					stop = "client"
					return
				}
				if matched >= int64(r.Limit) {
					stop = "limit"
					return
				}
			}
			if r.MaxScan > 0 && scanned >= r.MaxScan {
				stop = "maxScan"
			}
		})
		if got {
			lastRecord = time.Now()
		}
		if stop == "client" {
			return nil
		}
		if stop != "" {
			return done(stop)
		}
		if !r.Live && pending <= 0 {
			return done("end")
		}
		if !r.Live && time.Since(lastRecord) > idleTimeout {
			// Remaining offsets are transaction markers or were compacted.
			return done("end")
		}
		if time.Since(lastProgress) > progressTick {
			lastProgress = time.Now()
			if err := emit(Event{Type: "progress", Scanned: scanned, Matched: matched, ElapsedMs: time.Since(began).Milliseconds()}); err != nil {
				return nil
			}
		}
	}
}

func recordSize(rec *kgo.Record) int {
	n := len(rec.Key) + len(rec.Value)
	for _, h := range rec.Headers {
		n += len(h.Key) + len(h.Value)
	}
	return n
}

func (c *Conn) toMessage(ctx context.Context, rec *kgo.Record, keyFmt, valFmt string) *Message {
	m := &Message{
		Partition: rec.Partition,
		Offset:    rec.Offset,
		Timestamp: rec.Timestamp.UnixMilli(),
		Key:       c.decode(ctx, rec.Key, keyFmt),
		Value:     c.decode(ctx, rec.Value, valFmt),
		Size:      len(rec.Key) + len(rec.Value),
		Headers:   make([]HeaderOut, 0, len(rec.Headers)),
	}
	for _, h := range rec.Headers {
		d := Decode(h.Value, FmtAuto)
		m.Headers = append(m.Headers, HeaderOut{Key: h.Key, Value: d.Text})
		m.Size += len(h.Key) + len(h.Value)
	}
	return m
}
