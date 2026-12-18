package server

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/sternho/kafkaclient/internal/kafka"
	"github.com/sternho/kafkaclient/internal/schemareg"
)

func (s *Server) registerPhase2(api *http.ServeMux) {
	api.HandleFunc("GET /api/clusters/{id}/schemas", s.listSubjects)
	api.HandleFunc("GET /api/clusters/{id}/schemas/{subject}", s.getSubject)
	api.HandleFunc("GET /api/clusters/{id}/schemas/{subject}/versions/{version}", s.getSubjectVersion)
	api.HandleFunc("POST /api/clusters/{id}/schemas/{subject}/check", s.checkSchema)
	api.HandleFunc("POST /api/clusters/{id}/schemas/{subject}/versions", s.registerSchema)
	api.HandleFunc("PUT /api/clusters/{id}/schemas/{subject}/compatibility", s.setCompatibility)
	api.HandleFunc("DELETE /api/clusters/{id}/schemas/{subject}", s.deleteSubject)
	api.HandleFunc("DELETE /api/clusters/{id}/schemas/{subject}/versions/{version}", s.deleteSchemaVersion)

	api.HandleFunc("GET /api/clusters/{id}/acls", s.listACLs)
	api.HandleFunc("POST /api/clusters/{id}/acls", s.createACL)
	api.HandleFunc("POST /api/clusters/{id}/acls/delete", s.deleteACL)

	api.HandleFunc("GET /api/clusters/{id}/brokers/{broker}/configs", s.brokerConfigs)
}

// registry returns the cluster's Schema Registry client.
func (s *Server) registry(w http.ResponseWriter, r *http.Request) (*kafka.Conn, *schemareg.Client, bool) {
	c, ok := s.conn(w, r)
	if !ok {
		return nil, nil, false
	}
	if c.Registry == nil {
		writeErr(w, http.StatusBadRequest, kafka.ErrNoRegistry)
		return nil, nil, false
	}
	return c, c.Registry, true
}

type subjectSummary struct {
	Subject    string `json:"subject"`
	Version    int    `json:"version"`
	ID         int    `json:"id"`
	SchemaType string `json:"schemaType"`
}

func (s *Server) listSubjects(w http.ResponseWriter, r *http.Request) {
	_, reg, ok := s.registry(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	// One request for everything where the registry supports it.
	latest, supported, err := reg.LatestSchemas(ctx)
	if err != nil {
		fail(w, err)
		return
	}
	out := []subjectSummary{}
	if supported {
		for _, sc := range latest {
			out = append(out, subjectSummary{Subject: sc.Subject, Version: sc.Version, ID: sc.ID, SchemaType: sc.Type()})
		}
	} else {
		names, err := reg.Subjects(ctx)
		if err != nil {
			fail(w, err)
			return
		}
		for _, n := range names {
			out = append(out, subjectSummary{Subject: n})
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) getSubject(w http.ResponseWriter, r *http.Request) {
	_, reg, ok := s.registry(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	subject := r.PathValue("subject")
	versions, err := reg.Versions(ctx, subject)
	if err != nil {
		fail(w, err)
		return
	}
	level, global, err := reg.Compatibility(ctx, subject)
	if err != nil {
		level = ""
	}
	writeJSON(w, http.StatusOK, map[string]any{"subject": subject, "versions": versions, "compatibility": level, "compatibilityIsGlobal": global})
}

func (s *Server) getSubjectVersion(w http.ResponseWriter, r *http.Request) {
	_, reg, ok := s.registry(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	sv, msgs, err := reg.SubjectMessages(ctx, r.PathValue("subject"), r.PathValue("version"))
	if err != nil {
		// The schema itself may still be readable even if it does not compile.
		if sv2, err2 := reg.SubjectVersion(ctx, r.PathValue("subject"), r.PathValue("version")); err2 == nil {
			writeJSON(w, http.StatusOK, map[string]any{"schema": sv2, "schemaType": sv2.Type(), "compileError": err.Error()})
			return
		}
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"schema": sv, "schemaType": sv.Type(), "messages": msgs})
}

type schemaInput struct {
	Schema     string                `json:"schema"`
	SchemaType string                `json:"schemaType"`
	References []schemareg.Reference `json:"references"`
}

func (in schemaInput) toSchema() schemareg.Schema {
	return schemareg.Schema{Schema: in.Schema, SchemaType: in.SchemaType, References: in.References}
}

func (s *Server) checkSchema(w http.ResponseWriter, r *http.Request) {
	_, reg, ok := s.registry(w, r)
	if !ok {
		return
	}
	var in schemaInput
	if !decode(w, r, &in) {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	compatible, msgs, err := reg.CheckCompatibility(ctx, r.PathValue("subject"), in.toSchema())
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"compatible": compatible, "messages": msgs})
}

func (s *Server) registerSchema(w http.ResponseWriter, r *http.Request) {
	c, reg, ok := s.registry(w, r)
	if !ok {
		return
	}
	if err := c.CheckWritable(); err != nil {
		fail(w, err)
		return
	}
	var in schemaInput
	if !decode(w, r, &in) {
		return
	}
	if in.Schema == "" {
		writeErr(w, http.StatusBadRequest, errors.New("schema is required"))
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	id, err := reg.Register(ctx, r.PathValue("subject"), in.toSchema())
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"id": id})
}

func (s *Server) setCompatibility(w http.ResponseWriter, r *http.Request) {
	c, reg, ok := s.registry(w, r)
	if !ok {
		return
	}
	if err := c.CheckWritable(); err != nil {
		fail(w, err)
		return
	}
	var in struct {
		Level string `json:"level"`
	}
	if !decode(w, r, &in) {
		return
	}
	switch in.Level {
	case "BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE", "NONE":
	default:
		writeErr(w, http.StatusBadRequest, errors.New("unknown compatibility level"))
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := reg.SetCompatibility(ctx, r.PathValue("subject"), in.Level); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) deleteSubject(w http.ResponseWriter, r *http.Request) {
	c, reg, ok := s.registry(w, r)
	if !ok {
		return
	}
	if err := c.CheckWritable(); err != nil {
		fail(w, err)
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := reg.DeleteSubject(ctx, r.PathValue("subject")); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) deleteSchemaVersion(w http.ResponseWriter, r *http.Request) {
	c, reg, ok := s.registry(w, r)
	if !ok {
		return
	}
	if err := c.CheckWritable(); err != nil {
		fail(w, err)
		return
	}
	v, err := strconv.Atoi(r.PathValue("version"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, errors.New("version must be a number"))
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := reg.DeleteVersion(ctx, r.PathValue("subject"), v); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---------- ACLs ----------

func (s *Server) listACLs(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	acls, err := c.ListACLs(ctx)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, acls)
}

func (s *Server) createACL(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	var a kafka.ACL
	if !decode(w, r, &a) {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := c.CreateACL(ctx, a); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) deleteACL(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	var a kafka.ACL
	if !decode(w, r, &a) {
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	n, err := c.DeleteACL(ctx, a)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"deleted": n})
}

// ---------- brokers ----------

func (s *Server) brokerConfigs(w http.ResponseWriter, r *http.Request) {
	c, ok := s.conn(w, r)
	if !ok {
		return
	}
	id, err := strconv.Atoi(r.PathValue("broker"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, errors.New("broker must be a number"))
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	cfg, err := c.BrokerConfigs(ctx, int32(id))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, cfg)
}
