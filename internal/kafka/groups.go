package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// GroupSummary is a row in the consumer group list.
type GroupSummary struct {
	Name         string   `json:"name"`
	State        string   `json:"state"`
	ProtocolType string   `json:"protocolType"`
	Protocol     string   `json:"protocol"`
	Members      int      `json:"members"`
	Coordinator  int32    `json:"coordinator"`
	Topics       []string `json:"topics"`
	TotalLag     int64    `json:"totalLag"`
	Error        string   `json:"error,omitempty"`
}

func lagTopics(l kadm.GroupLag) []string {
	ts := make([]string, 0, len(l))
	for t := range l {
		ts = append(ts, t)
	}
	sort.Strings(ts)
	return ts
}

// ListGroups lists consumer groups with total lag.
func (c *Conn) ListGroups(ctx context.Context) ([]GroupSummary, error) {
	lgs, err := c.Admin.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(lgs))
	for n := range lgs {
		names = append(names, n)
	}
	out := make([]GroupSummary, 0, len(names))
	if len(names) == 0 {
		return out, nil
	}
	lags, err := c.Admin.Lag(ctx, names...)
	if err != nil {
		// Fall back to the plain list if lag cannot be computed.
		for _, g := range lgs.Sorted() {
			out = append(out, GroupSummary{Name: g.Group, State: g.State, ProtocolType: g.ProtocolType, Coordinator: g.Coordinator, TotalLag: -1, Error: err.Error()})
		}
		return out, nil
	}
	for _, n := range names {
		lg := lgs[n]
		s := GroupSummary{Name: n, State: lg.State, ProtocolType: lg.ProtocolType, Coordinator: lg.Coordinator}
		if l, ok := lags[n]; ok {
			s.State = l.State
			s.Protocol = l.Protocol
			s.Members = len(l.Members)
			s.Coordinator = l.Coordinator.NodeID
			s.Topics = lagTopics(l.Lag)
			s.TotalLag = l.Lag.Total()
			if e := l.Error(); e != nil {
				s.Error = e.Error()
			}
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// GroupMember is a member of a group.
type GroupMember struct {
	MemberID   string   `json:"memberId"`
	InstanceID string   `json:"instanceId"`
	ClientID   string   `json:"clientId"`
	ClientHost string   `json:"clientHost"`
	Assigned   []string `json:"assigned"` // "topic-partition"
}

// GroupOffset is one partition's committed offset and lag.
type GroupOffset struct {
	Topic       string `json:"topic"`
	Partition   int32  `json:"partition"`
	Committed   int64  `json:"committed"` // -1 if none
	StartOffset int64  `json:"startOffset"`
	EndOffset   int64  `json:"endOffset"`
	Lag         int64  `json:"lag"`
	MemberID    string `json:"memberId"`
	ClientID    string `json:"clientId"`
	Host        string `json:"host"`
	Error       string `json:"error,omitempty"`
}

// GroupDetail describes a consumer group.
type GroupDetail struct {
	GroupSummary
	MemberList []GroupMember `json:"memberList"`
	Offsets    []GroupOffset `json:"offsets"`
}

// GetGroup describes one group.
func (c *Conn) GetGroup(ctx context.Context, group string) (*GroupDetail, error) {
	lags, err := c.Admin.Lag(ctx, group)
	if err != nil {
		return nil, err
	}
	l, ok := lags[group]
	if !ok {
		return nil, fmt.Errorf("group %s not found", group)
	}
	if l.DescribeErr != nil {
		return nil, l.DescribeErr
	}
	d := &GroupDetail{GroupSummary: GroupSummary{
		Name: group, State: l.State, ProtocolType: l.ProtocolType, Protocol: l.Protocol,
		Members: len(l.Members), Coordinator: l.Coordinator.NodeID, Topics: lagTopics(l.Lag), TotalLag: l.Lag.Total(),
	}}
	if l.FetchErr != nil {
		d.Error = l.FetchErr.Error()
	}
	for _, m := range l.Members {
		gm := GroupMember{MemberID: m.MemberID, ClientID: m.ClientID, ClientHost: m.ClientHost}
		if m.InstanceID != nil {
			gm.InstanceID = *m.InstanceID
		}
		if a, ok := m.Assigned.AsConsumer(); ok {
			for _, t := range a.Topics {
				for _, p := range t.Partitions {
					gm.Assigned = append(gm.Assigned, fmt.Sprintf("%s-%d", t.Topic, p))
				}
			}
		}
		d.MemberList = append(d.MemberList, gm)
	}
	for _, ml := range l.Lag.Sorted() {
		o := GroupOffset{Topic: ml.Topic, Partition: ml.Partition, Committed: ml.Commit.At, StartOffset: ml.Start.Offset, EndOffset: ml.End.Offset, Lag: ml.Lag}
		if ml.Member != nil {
			o.MemberID, o.ClientID, o.Host = ml.Member.MemberID, ml.Member.ClientID, ml.Member.ClientHost
		}
		if ml.Err != nil {
			o.Error = ml.Err.Error()
		}
		d.Offsets = append(d.Offsets, o)
	}
	return d, nil
}

// ResetOffsetsReq describes an offset reset.
type ResetOffsetsReq struct {
	// Topics to reset; empty means every topic the group has offsets for.
	Topics []string `json:"topics"`
	// Partitions restricts the reset when exactly one topic is given.
	Partitions []int32 `json:"partitions"`
	// Strategy: earliest, latest, offset, timestamp, shift.
	Strategy  string `json:"strategy"`
	Offset    int64  `json:"offset"`
	Timestamp int64  `json:"timestamp"` // unix millis
	Shift     int64  `json:"shift"`     // may be negative
	DryRun    bool   `json:"dryRun"`
}

// ResetRow is the planned change for one partition.
type ResetRow struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Current   int64  `json:"current"`
	New       int64  `json:"new"`
	Error     string `json:"error,omitempty"`
}

// ErrGroupActive is returned when resetting a group with live members.
var ErrGroupActive = errors.New("the consumer group has active members; stop all consumers of this group before resetting offsets")

// ResetOffsets plans and (unless DryRun) commits new offsets for a group.
func (c *Conn) ResetOffsets(ctx context.Context, group string, r ResetOffsetsReq) ([]ResetRow, error) {
	if !r.DryRun {
		if err := c.CheckWritable(); err != nil {
			return nil, err
		}
	}
	dgs, err := c.Admin.DescribeGroups(ctx, group)
	if err != nil {
		return nil, err
	}
	dg, err := dgs.On(group, nil)
	if err != nil {
		return nil, err
	}
	if len(dg.Members) > 0 && !r.DryRun {
		return nil, ErrGroupActive
	}
	committed, err := c.Admin.FetchOffsets(ctx, group)
	if err != nil {
		return nil, err
	}
	topics := r.Topics
	if len(topics) == 0 {
		seen := map[string]bool{}
		committed.Each(func(o kadm.OffsetResponse) {
			if !seen[o.Topic] {
				seen[o.Topic] = true
				topics = append(topics, o.Topic)
			}
		})
		sort.Strings(topics)
	}
	if len(topics) == 0 {
		return nil, errors.New("the group has no committed offsets; choose a topic to reset")
	}
	starts, err := c.Admin.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	ends, err := c.Admin.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	var at kadm.ListedOffsets
	if r.Strategy == "timestamp" {
		if at, err = c.Admin.ListOffsetsAfterMilli(ctx, r.Timestamp, topics...); err != nil {
			return nil, err
		}
	}
	onlyParts := map[int32]bool{}
	if len(topics) == 1 {
		for _, p := range r.Partitions {
			onlyParts[p] = true
		}
	}

	var rows []ResetRow
	var commit kadm.Offsets
	ends.Each(func(e kadm.ListedOffset) {
		if len(onlyParts) > 0 && !onlyParts[e.Partition] {
			return
		}
		row := ResetRow{Topic: e.Topic, Partition: e.Partition, Current: -1}
		if co, ok := committed.Lookup(e.Topic, e.Partition); ok && co.Err == nil {
			row.Current = co.At
		}
		st, _ := starts.Lookup(e.Topic, e.Partition)
		if e.Err != nil || st.Err != nil {
			row.Error = errors.Join(e.Err, st.Err).Error()
			rows = append(rows, row)
			return
		}
		var target int64
		switch r.Strategy {
		case "earliest":
			target = st.Offset
		case "latest":
			target = e.Offset
		case "offset":
			target = r.Offset
		case "timestamp":
			t, ok := at.Lookup(e.Topic, e.Partition)
			if !ok || t.Err != nil || t.Offset < 0 {
				target = e.Offset // no record after the timestamp
			} else {
				target = t.Offset
			}
		case "shift":
			base := row.Current
			if base < 0 {
				base = e.Offset
			}
			target = base + r.Shift
		default:
			row.Error = "unknown strategy " + r.Strategy
			rows = append(rows, row)
			return
		}
		// Clamp into the valid range.
		target = max(st.Offset, min(target, e.Offset))
		row.New = target
		rows = append(rows, row)
		commit.AddOffset(e.Topic, e.Partition, target, -1)
	})
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Topic != rows[j].Topic {
			return rows[i].Topic < rows[j].Topic
		}
		return rows[i].Partition < rows[j].Partition
	})
	if r.DryRun || len(commit) == 0 {
		return rows, nil
	}
	cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	res, err := c.Admin.CommitOffsets(cctx, group, commit)
	if err != nil {
		return nil, err
	}
	for i := range rows {
		if o, ok := res.Lookup(rows[i].Topic, rows[i].Partition); ok && o.Err != nil {
			rows[i].Error = o.Err.Error()
		}
	}
	return rows, nil
}

// DeleteGroup deletes a consumer group.
func (c *Conn) DeleteGroup(ctx context.Context, group string) error {
	if err := c.CheckWritable(); err != nil {
		return err
	}
	rs, err := c.Admin.DeleteGroups(ctx, group)
	if err != nil {
		return err
	}
	r, ok := rs[group]
	if ok && r.Err != nil {
		return r.Err
	}
	return nil
}
