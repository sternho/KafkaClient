package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/sternho/kafkaclient/internal/config"
	"github.com/sternho/kafkaclient/internal/kafka"
)

// ---------- clusters ----------

type saslView struct {
	Mechanism   string `json:"mechanism"`
	Username    string `json:"username"`
	PasswordSet bool   `json:"passwordSet"`
	// Password is only read on input; nil keeps the stored password.
	Password *string `json:"password,omitempty"`
}

type tlsView struct {
	config.TLS
	KeyPEMSet bool    `json:"keyPemSet"`
	KeyPEM    *string `json:"keyPem,omitempty"`
}

type clusterView struct {
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	BootstrapServers []string `json:"bootstrapServers"`
	Security         string   `json:"security"`
	SASL             saslView `json:"sasl"`
	TLS              tlsView  `json:"tls"`
	ReadOnly         bool     `json:"readOnly"`
	Color            string   `json:"color"`
}

func toView(c config.Cluster) clusterView {
	return clusterView{
		ID: c.ID, Name: c.Name, BootstrapServers: c.BootstrapServers, Security: c.Security,
		SASL:     saslView{Mechanism: c.SASL.Mechanism, Username: c.SASL.Username, PasswordSet: c.SASL.Password != ""},
		TLS:      tlsView{TLS: c.TLS, KeyPEMSet: c.TLS.KeyPEM != ""},
		ReadOnly: c.ReadOnly, Color: c.Color,
	}
}

// fromView merges input with the stored profile so omitted secrets are kept.
func (s *Server) fromView(v clusterView) config.Cluster {
	c := config.Cluster{
		ID: v.ID, Name: v.Name, Security: v.Security, ReadOnly: v.ReadOnly, Color: v.Color,
		SASL: config.SASL{Mechanism: v.SASL.Mechanism, Username: v.SASL.Username},
		TLS:  v.TLS.TLS,
	}
	for _, b := range v.BootstrapServers {
		if b != "" {
			c.BootstrapServers = append(c.BootstrapServers, b)
		}
	}
	old, hasOld := s.Store.Cluster(v.ID)
	if v.SASL.Password != nil {
		c.SASL.Password = *v.SASL.Password
	} else if hasOld {
		c.SASL.Password = old.SASL.Password
	}
	if v.TLS.KeyPEM != nil {
		c.TLS.KeyPEM = *v.TLS.KeyPEM
	} else if hasOld {
		c.TLS.KeyPEM = old.TLS.KeyPEM
	}
	return c
}

func (s *Server) listClusters(w http.ResponseWriter, _ *http.Request) {
	out := []clusterView{}
	for _, c := range s.Store.Clusters() {
		out = append(out, toView(c))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) saveCluster(w http.ResponseWriter, r *http.Request) {
	var v clusterView
	if !decode(w, r, &v) {
		return
	}
	if id := r.PathValue("id"); id != "" {
		v.ID = id
	} else {
		v.ID = ""
	}
	c, err := s.Store.SaveCluster(s.fromView(v))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	s.Manager.Invalidate(c.ID)
	writeJSON(w, http.StatusOK, toView(c))
}

func (s *Server) deleteCluster(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.Store.DeleteCluster(id); err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	s.Manager.Invalidate(id)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) testCluster(w http.ResponseWriter, r *http.Request) {
	var v clusterView
	if !decode(w, r, &v) {
		return
	}
	c := s.fromView(v)
	if err := c.Validate(); err != nil {
		writeJSON(w, http.StatusOK, kafka.TestResult{Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, kafka.Test(r.Context(), c, s.Manager.Env()))
}

// ---------- cluster data ----------

func timeout(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), 30*time.Second)
}

func (s *Server) overview(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	o, err := c.GetOverview(ctx)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, o)
}

func (s *Server) listTopics(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	ts, err := c.ListTopics(ctx)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ts)
}

func (s *Server) createTopic(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	var req kafka.CreateTopicReq
	if !decode(w, r, &req) {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := c.CreateTopic(ctx, req); err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"name": req.Name})
}

func (s *Server) getTopic(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	t, err := c.GetTopic(ctx, r.PathValue("topic"))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) deleteTopic(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := c.DeleteTopic(ctx, r.PathValue("topic")); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) getTopicConfigs(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	cfg, err := c.GetTopicConfigs(ctx, r.PathValue("topic"))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, cfg)
}

func (s *Server) alterTopicConfigs(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	var req kafka.AlterTopicConfigsReq
	if !decode(w, r, &req) {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := c.AlterTopicConfigs(ctx, r.PathValue("topic"), req); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) setPartitions(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	var req struct {
		Total int `json:"total"`
	}
	if !decode(w, r, &req) {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := c.SetPartitions(ctx, r.PathValue("topic"), req.Total); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) purgeTopic(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	var req struct {
		Partitions []int32 `json:"partitions"`
	}
	if !decode(w, r, &req) {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := c.PurgeTopic(ctx, r.PathValue("topic"), req.Partitions); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// consume streams events as newline-delimited JSON until the scan ends or
// the browser aborts the request.
func (s *Server) consume(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	var req kafka.ConsumeReq
	if !decode(w, r, &req) {
		return
	}
	if err := req.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	bw := bufio.NewWriterSize(w, 64<<10)
	enc := json.NewEncoder(bw)
	lastFlush := time.Now()
	flush := func() error {
		if err := bw.Flush(); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		lastFlush = time.Now()
		return nil
	}
	emit := func(e kafka.Event) error {
		if err := enc.Encode(e); err != nil {
			return err
		}
		if e.Type != "message" || time.Since(lastFlush) > 100*time.Millisecond {
			return flush()
		}
		return nil
	}
	if err := c.Consume(r.Context(), r.PathValue("topic"), req, emit); err != nil && !errors.Is(err, context.Canceled) {
		_ = enc.Encode(kafka.Event{Type: "error", Error: kafka.FriendlyError(err)})
	}
	_ = flush()
}

func (s *Server) produce(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	req := kafka.ProduceReq{Partition: -1}
	if !decode(w, r, &req) {
		return
	}
	res, err := c.Produce(r.Context(), r.PathValue("topic"), req)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// ---------- groups ----------

func (s *Server) listGroups(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	gs, err := c.ListGroups(ctx)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, gs)
}

func (s *Server) getGroup(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	g, err := c.GetGroup(ctx, r.PathValue("group"))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, g)
}

func (s *Server) resetGroup(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	var req kafka.ResetOffsetsReq
	if !decode(w, r, &req) {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	rows, err := c.ResetOffsets(ctx, r.PathValue("group"), req)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rows)
}

func (s *Server) deleteGroup(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := c.DeleteGroup(ctx, r.PathValue("group")); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---------- templates ----------

func (s *Server) listTemplates(w http.ResponseWriter, _ *http.Request) {
	ts := s.Store.Templates()
	if ts == nil {
		ts = []config.Template{}
	}
	writeJSON(w, http.StatusOK, ts)
}

func (s *Server) saveTemplate(w http.ResponseWriter, r *http.Request) {
	var t config.Template
	if !decode(w, r, &t) {
		return
	}
	t.ID = r.PathValue("id")
	t, err := s.Store.SaveTemplate(t)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) deleteTemplate(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.DeleteTemplate(r.PathValue("id")); err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
