package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// ---------- Overview ----------

// Broker is one broker in the overview.
type Broker struct {
	ID         int32  `json:"id"`
	Host       string `json:"host"`
	Port       int32  `json:"port"`
	Rack       string `json:"rack"`
	Controller bool   `json:"controller"`
	Leaders    int    `json:"leaders"`
	Replicas   int    `json:"replicas"`
	Version    string `json:"version"`
}

// Overview summarizes a cluster.
type Overview struct {
	ClusterID           string   `json:"clusterId"`
	Controller          int32    `json:"controller"`
	Version             string   `json:"version"`
	Brokers             []Broker `json:"brokers"`
	Topics              int      `json:"topics"`
	InternalTopics      int      `json:"internalTopics"`
	Partitions          int      `json:"partitions"`
	UnderReplicated     int      `json:"underReplicated"`
	Offline             int      `json:"offline"`
	ConsumerGroups      int      `json:"consumerGroups"`
	ConsumerGroupsError string   `json:"consumerGroupsError,omitempty"`
}

// GetOverview builds the cluster overview.
func (c *Conn) GetOverview(ctx context.Context) (*Overview, error) {
	md, err := c.Admin.Metadata(ctx)
	if err != nil {
		return nil, err
	}
	o := &Overview{ClusterID: md.Cluster, Controller: md.Controller}
	byID := map[int32]*Broker{}
	for _, b := range md.Brokers {
		br := Broker{ID: b.NodeID, Host: b.Host, Port: b.Port, Controller: b.NodeID == md.Controller}
		if b.Rack != nil {
			br.Rack = *b.Rack
		}
		o.Brokers = append(o.Brokers, br)
	}
	for i := range o.Brokers {
		byID[o.Brokers[i].ID] = &o.Brokers[i]
	}
	for _, t := range md.Topics {
		if t.IsInternal {
			o.InternalTopics++
		} else {
			o.Topics++
		}
		for _, p := range t.Partitions {
			o.Partitions++
			if len(p.ISR) < len(p.Replicas) {
				o.UnderReplicated++
			}
			if p.Leader < 0 {
				o.Offline++
			} else if b := byID[p.Leader]; b != nil {
				b.Leaders++
			}
			for _, r := range p.Replicas {
				if b := byID[r]; b != nil {
					b.Replicas++
				}
			}
		}
	}
	if v, err := c.Admin.ApiVersions(ctx); err == nil {
		for _, bv := range v.Sorted() {
			if bv.Err != nil {
				continue
			}
			g := bv.VersionGuess()
			if b := byID[bv.NodeID]; b != nil {
				b.Version = g
			}
			if o.Version == "" {
				o.Version = g
			}
		}
	}
	if gs, err := c.Admin.ListGroups(ctx); err == nil {
		o.ConsumerGroups = len(gs)
	} else {
		o.ConsumerGroupsError = err.Error()
	}
	return o, nil
}

// ---------- Topics ----------

// TopicSummary is a row in the topic list.
type TopicSummary struct {
	Name              string `json:"name"`
	Internal          bool   `json:"internal"`
	Partitions        int    `json:"partitions"`
	ReplicationFactor int    `json:"replicationFactor"`
	Messages          int64  `json:"messages"`
	Size              int64  `json:"size"` // -1 if unknown
	UnderReplicated   int    `json:"underReplicated"`
	Error             string `json:"error,omitempty"`
}

// topicSizes returns the per-partition size (largest replica) by topic,
// or nil if log dirs cannot be described (e.g. missing permissions).
func (c *Conn) topicSizes(ctx context.Context, topics ...string) map[string]map[int32]int64 {
	var set kadm.TopicsSet
	if len(topics) > 0 {
		set = make(kadm.TopicsSet)
		for _, t := range topics {
			set.Add(t)
		}
	}
	all, err := c.Admin.DescribeAllLogDirs(ctx, set)
	if err != nil {
		return nil
	}
	out := map[string]map[int32]int64{}
	all.Each(func(d kadm.DescribedLogDir) {
		d.Topics.Each(func(p kadm.DescribedLogDirPartition) {
			m := out[p.Topic]
			if m == nil {
				m = map[int32]int64{}
				out[p.Topic] = m
			}
			if p.Size > m[p.Partition] {
				m[p.Partition] = p.Size
			}
		})
	})
	return out
}

const maxPartitionsForSizes = 3000

// ListTopics lists all topics with counts.
func (c *Conn) ListTopics(ctx context.Context) ([]TopicSummary, error) {
	tds, err := c.Admin.ListTopicsWithInternal(ctx)
	if err != nil {
		return nil, err
	}
	starts, _ := c.Admin.ListStartOffsets(ctx)
	ends, _ := c.Admin.ListEndOffsets(ctx)
	// Describing log dirs of every partition is the heaviest call here; on
	// big clusters skip it (sizes show "–"; topic pages still show sizes).
	var sizes map[string]map[int32]int64
	total := 0
	for _, t := range tds {
		total += len(t.Partitions)
	}
	if total <= maxPartitionsForSizes {
		sizes = c.topicSizes(ctx)
	}
	out := make([]TopicSummary, 0, len(tds))
	for _, t := range tds {
		s := TopicSummary{Name: t.Topic, Internal: t.IsInternal, Partitions: len(t.Partitions), Size: -1}
		if t.Err != nil {
			s.Error = t.Err.Error()
		}
		for _, p := range t.Partitions {
			if len(p.Replicas) > s.ReplicationFactor {
				s.ReplicationFactor = len(p.Replicas)
			}
			if len(p.ISR) < len(p.Replicas) {
				s.UnderReplicated++
			}
			st, ok1 := starts.Lookup(t.Topic, p.Partition)
			en, ok2 := ends.Lookup(t.Topic, p.Partition)
			if ok1 && ok2 && st.Err == nil && en.Err == nil && en.Offset > st.Offset {
				s.Messages += en.Offset - st.Offset
			}
		}
		if sizes != nil {
			s.Size = 0
			for _, sz := range sizes[t.Topic] {
				s.Size += sz
			}
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// PartitionInfo describes one partition.
type PartitionInfo struct {
	Partition   int32   `json:"partition"`
	Leader      int32   `json:"leader"`
	Replicas    []int32 `json:"replicas"`
	ISR         []int32 `json:"isr"`
	Offline     []int32 `json:"offline"`
	StartOffset int64   `json:"startOffset"`
	EndOffset   int64   `json:"endOffset"`
	Messages    int64   `json:"messages"`
	Size        int64   `json:"size"`
	Error       string  `json:"error,omitempty"`
}

// TopicDetail describes a topic.
type TopicDetail struct {
	Name              string          `json:"name"`
	Internal          bool            `json:"internal"`
	ReplicationFactor int             `json:"replicationFactor"`
	Partitions        []PartitionInfo `json:"partitions"`
	Messages          int64           `json:"messages"`
	Size              int64           `json:"size"`
}

// ErrTopicNotFound is returned when a topic does not exist.
var ErrTopicNotFound = errors.New("topic not found")

// partitionCount returns the number of partitions of a topic.
func (c *Conn) partitionCount(ctx context.Context, topic string) (int, error) {
	tds, err := c.Admin.ListTopicsWithInternal(ctx, topic)
	if err != nil {
		return 0, err
	}
	td, ok := tds[topic]
	if !ok || errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
		return 0, ErrTopicNotFound
	}
	if td.Err != nil {
		return 0, td.Err
	}
	return len(td.Partitions), nil
}

// GetTopic returns topic details.
func (c *Conn) GetTopic(ctx context.Context, topic string) (*TopicDetail, error) {
	tds, err := c.Admin.ListTopicsWithInternal(ctx, topic)
	if err != nil {
		return nil, err
	}
	td, ok := tds[topic]
	if !ok || errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
		return nil, ErrTopicNotFound
	}
	if td.Err != nil {
		return nil, td.Err
	}
	starts, _ := c.Admin.ListStartOffsets(ctx, topic)
	ends, _ := c.Admin.ListEndOffsets(ctx, topic)
	sizes := c.topicSizes(ctx, topic)
	d := &TopicDetail{Name: topic, Internal: td.IsInternal, Size: -1}
	if sizes != nil {
		d.Size = 0
	}
	for _, p := range td.Partitions.Sorted() {
		pi := PartitionInfo{Partition: p.Partition, Leader: p.Leader, Replicas: p.Replicas, ISR: p.ISR, Offline: p.OfflineReplicas, StartOffset: -1, EndOffset: -1, Size: -1}
		if p.Err != nil {
			pi.Error = p.Err.Error()
		}
		if len(p.Replicas) > d.ReplicationFactor {
			d.ReplicationFactor = len(p.Replicas)
		}
		if st, ok := starts.Lookup(topic, p.Partition); ok && st.Err == nil {
			pi.StartOffset = st.Offset
		}
		if en, ok := ends.Lookup(topic, p.Partition); ok && en.Err == nil {
			pi.EndOffset = en.Offset
		}
		if pi.StartOffset >= 0 && pi.EndOffset > pi.StartOffset {
			pi.Messages = pi.EndOffset - pi.StartOffset
		}
		if sizes != nil {
			pi.Size = sizes[topic][p.Partition]
			d.Size += pi.Size
		}
		d.Messages += pi.Messages
		d.Partitions = append(d.Partitions, pi)
	}
	return d, nil
}

// CreateTopicReq creates a topic.
type CreateTopicReq struct {
	Name              string            `json:"name"`
	Partitions        int32             `json:"partitions"`
	ReplicationFactor int16             `json:"replicationFactor"`
	Configs           map[string]string `json:"configs"`
}

// CreateTopic creates a topic. Partitions/RF of -1 use broker defaults.
func (c *Conn) CreateTopic(ctx context.Context, r CreateTopicReq) error {
	if err := c.CheckWritable(); err != nil {
		return err
	}
	if strings.TrimSpace(r.Name) == "" {
		return errors.New("topic name is required")
	}
	if r.Partitions == 0 {
		r.Partitions = -1
	}
	if r.ReplicationFactor == 0 {
		r.ReplicationFactor = -1
	}
	cfg := map[string]*string{}
	for k, v := range r.Configs {
		if strings.TrimSpace(k) == "" {
			continue
		}
		cfg[k] = &v
	}
	_, err := c.Admin.CreateTopic(ctx, r.Partitions, r.ReplicationFactor, cfg, r.Name)
	return err
}

// DeleteTopic deletes a topic.
func (c *Conn) DeleteTopic(ctx context.Context, topic string) error {
	if err := c.CheckWritable(); err != nil {
		return err
	}
	rs, err := c.Admin.DeleteTopics(ctx, topic)
	if err != nil {
		return err
	}
	return rs.Error()
}

// SetPartitions increases the partition count to total.
func (c *Conn) SetPartitions(ctx context.Context, topic string, total int) error {
	if err := c.CheckWritable(); err != nil {
		return err
	}
	rs, err := c.Admin.UpdatePartitions(ctx, total, topic)
	if err != nil {
		return err
	}
	return rs.Error()
}

// PurgeTopic deletes all records currently in the topic. Partitions are
// listed explicitly so callers can purge a subset.
func (c *Conn) PurgeTopic(ctx context.Context, topic string, partitions []int32) error {
	if err := c.CheckWritable(); err != nil {
		return err
	}
	ends, err := c.Admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	if err := ends.Error(); err != nil {
		return err
	}
	want := map[int32]bool{}
	for _, p := range partitions {
		want[p] = true
	}
	var os kadm.Offsets
	ends.Each(func(l kadm.ListedOffset) {
		if len(want) == 0 || want[l.Partition] {
			os.AddOffset(l.Topic, l.Partition, l.Offset, -1)
		}
	})
	rs, err := c.Admin.DeleteRecords(ctx, os)
	if err != nil {
		return err
	}
	for _, r := range rs.Sorted() {
		if r.Err != nil {
			if errors.Is(r.Err, kerr.PolicyViolation) {
				return fmt.Errorf("partition %d: %w (compacted topics cannot be purged)", r.Partition, r.Err)
			}
			return fmt.Errorf("partition %d: %w", r.Partition, r.Err)
		}
	}
	return nil
}

// ConfigEntry is a topic config value.
type ConfigEntry struct {
	Name      string  `json:"name"`
	Value     *string `json:"value"`
	Sensitive bool    `json:"sensitive"`
	Source    string  `json:"source"`
	IsDefault bool    `json:"isDefault"`
	Default   *string `json:"default"`
}

// GetTopicConfigs returns all configs for a topic.
func (c *Conn) GetTopicConfigs(ctx context.Context, topic string) ([]ConfigEntry, error) {
	rcs, err := c.Admin.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return nil, err
	}
	rc, err := rcs.On(topic, nil)
	if err != nil {
		return nil, err
	}
	out := make([]ConfigEntry, 0, len(rc.Configs))
	for _, cf := range rc.Configs {
		src := cf.Source.String()
		e := ConfigEntry{
			Name: cf.Key, Value: cf.Value, Sensitive: cf.Sensitive, Source: src,
			IsDefault: src == "DEFAULT_CONFIG" || src == "STATIC_BROKER_CONFIG" || src == "DYNAMIC_DEFAULT_BROKER_CONFIG",
		}
		for _, s := range cf.Synonyms {
			if s.Source.String() != src {
				e.Default = s.Value
				break
			}
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// AlterTopicConfigsReq sets and resets configs.
type AlterTopicConfigsReq struct {
	Set   map[string]string `json:"set"`
	Reset []string          `json:"reset"`
}

// AlterTopicConfigs incrementally changes topic configs.
func (c *Conn) AlterTopicConfigs(ctx context.Context, topic string, r AlterTopicConfigsReq) error {
	if err := c.CheckWritable(); err != nil {
		return err
	}
	var alters []kadm.AlterConfig
	for k, v := range r.Set {
		alters = append(alters, kadm.AlterConfig{Op: kadm.SetConfig, Name: k, Value: &v})
	}
	for _, k := range r.Reset {
		alters = append(alters, kadm.AlterConfig{Op: kadm.DeleteConfig, Name: k})
	}
	if len(alters) == 0 {
		return nil
	}
	rs, err := c.Admin.AlterTopicConfigs(ctx, alters, topic)
	if err != nil {
		return err
	}
	r0, err := rs.On(topic, nil)
	if err != nil {
		return err
	}
	if r0.Err != nil {
		if r0.ErrMessage != "" {
			return fmt.Errorf("%w: %s", r0.Err, r0.ErrMessage)
		}
		return r0.Err
	}
	return nil
}
