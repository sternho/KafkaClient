// Package schemareg is a small client for Confluent-compatible Schema
// Registries plus Avro, Protobuf and JSON Schema (de)serializers for the
// Confluent wire format.
//
// To keep load on the registry minimal, schemas by id (immutable) are cached
// for the life of the client, concurrent lookups of the same id share one
// request, and failed lookups are remembered for a minute. The client never
// registers schemas on its own.
package schemareg

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Schema types as named by the registry.
const (
	TypeAvro     = "AVRO"
	TypeProtobuf = "PROTOBUF"
	TypeJSON     = "JSON"
)

// Reference is a schema reference (an import of another subject version).
type Reference struct {
	Name    string `json:"name"`
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

// Schema is a schema as returned by the registry.
type Schema struct {
	ID         int         `json:"id"`
	Subject    string      `json:"subject,omitempty"`
	Version    int         `json:"version,omitempty"`
	SchemaType string      `json:"schemaType,omitempty"`
	Schema     string      `json:"schema"`
	References []Reference `json:"references,omitempty"`
}

// Type returns the schema type, defaulting to AVRO as the registry does.
func (s *Schema) Type() string {
	if s.SchemaType == "" {
		return TypeAvro
	}
	return s.SchemaType
}

// Config configures a client.
type Config struct {
	URL      string
	Username string
	Password string
	Token    string
	TLS      *tls.Config // nil = system defaults
}

// Error is an error returned by the registry.
type Error struct {
	Status  int
	Code    int    `json:"error_code"`
	Message string `json:"message"`
}

func (e *Error) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("schema registry: %s (HTTP %d)", e.Message, e.Status)
	}
	return fmt.Sprintf("schema registry: HTTP %d", e.Status)
}

// IsNotFound reports whether err is a registry 404.
func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusNotFound
}

type cacheEntry struct {
	done chan struct{}
	s    *Schema
	err  error
	at   time.Time
}

// Client talks to one registry.
type Client struct {
	base *url.URL
	cfg  Config
	http *http.Client

	mu        sync.Mutex
	byID      map[int]*cacheEntry
	byVersion map[string]*cacheEntry // "subject\x00version" for numeric versions
	codecs    map[int]*codecEntry
}

// New creates a client.
func New(cfg Config) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(cfg.URL, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid Schema Registry URL %q", cfg.URL)
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if cfg.TLS != nil {
		tr.TLSClientConfig = cfg.TLS
	}
	tr.MaxConnsPerHost = 4 // never hammer the registry
	return &Client{
		base:      u,
		cfg:       cfg,
		http:      &http.Client{Transport: tr, Timeout: 15 * time.Second},
		byID:      map[int]*cacheEntry{},
		byVersion: map[string]*cacheEntry{},
		codecs:    map[int]*codecEntry{},
	}, nil
}

const negativeTTL = time.Minute

func (c *Client) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	u := *c.base
	u.Path = c.base.Path + path
	u.RawPath = ""
	if query != nil {
		u.RawQuery = query.Encode()
	}
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), rd)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/vnd.schemaregistry.v1+json, application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	}
	req.Header.Set("User-Agent", "kafkaclient-ui")
	switch {
	case c.cfg.Token != "":
		req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	case c.cfg.Username != "":
		req.SetBasicAuth(c.cfg.Username, c.cfg.Password)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("schema registry: %w", err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 64<<20))
	if err != nil {
		return err
	}
	if res.StatusCode >= 300 {
		e := &Error{Status: res.StatusCode}
		_ = json.Unmarshal(data, e)
		if e.Message == "" && res.StatusCode == http.StatusUnauthorized {
			e.Message = "unauthorized: check the Schema Registry username/password or token"
		}
		return e
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("schema registry: unexpected response: %w", err)
		}
	}
	return nil
}

// cached runs fetch once per key, sharing the result between concurrent
// callers; errors are kept for negativeTTL.
func (c *Client) cached(m map[string]*cacheEntry, key string, fetch func() (*Schema, error)) (*Schema, error) {
	c.mu.Lock()
	e, ok := m[key]
	if ok {
		select {
		case <-e.done:
			if e.err != nil && time.Since(e.at) > negativeTTL {
				ok = false
			}
		default:
		}
	}
	if !ok {
		e = &cacheEntry{done: make(chan struct{})}
		m[key] = e
		c.mu.Unlock()
		e.s, e.err = fetch()
		e.at = time.Now()
		close(e.done)
		return e.s, e.err
	}
	c.mu.Unlock()
	<-e.done
	return e.s, e.err
}

// SchemaByID returns the schema with a global id (cached).
func (c *Client) SchemaByID(ctx context.Context, id int) (*Schema, error) {
	return c.cachedID(id, func() (*Schema, error) {
		var s Schema
		// Use a background context so one cancelled caller does not
		// poison the shared result.
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		if err := c.do(cctx, http.MethodGet, "/schemas/ids/"+strconv.Itoa(id), nil, nil, &s); err != nil {
			return nil, err
		}
		s.ID = id
		return &s, nil
	})
}

func (c *Client) cachedID(id int, fetch func() (*Schema, error)) (*Schema, error) {
	c.mu.Lock()
	e, ok := c.byID[id]
	if ok {
		select {
		case <-e.done:
			if e.err != nil && time.Since(e.at) > negativeTTL {
				ok = false
			}
		default:
		}
	}
	if !ok {
		e = &cacheEntry{done: make(chan struct{})}
		c.byID[id] = e
		c.mu.Unlock()
		e.s, e.err = fetch()
		e.at = time.Now()
		close(e.done)
		return e.s, e.err
	}
	c.mu.Unlock()
	<-e.done
	return e.s, e.err
}

// SubjectVersion returns a subject version ("latest" or a number).
// Numeric versions are immutable and cached; "latest" is always fetched.
func (c *Client) SubjectVersion(ctx context.Context, subject, version string) (*Schema, error) {
	if version == "" {
		version = "latest"
	}
	fetch := func() (*Schema, error) {
		var s Schema
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		if err := c.do(cctx, http.MethodGet, "/subjects/"+url.PathEscape(subject)+"/versions/"+url.PathEscape(version), nil, nil, &s); err != nil {
			return nil, err
		}
		return &s, nil
	}
	if _, err := strconv.Atoi(version); err != nil {
		return fetch()
	}
	return c.cached(c.byVersion, subject+"\x00"+version, fetch)
}

// Subjects lists subject names.
func (c *Client) Subjects(ctx context.Context) ([]string, error) {
	var out []string
	err := c.do(ctx, http.MethodGet, "/subjects", nil, nil, &out)
	return out, err
}

// LatestSchemas returns the latest schema of every subject in one request
// (GET /schemas?latestOnly=true, Confluent 7+). ok is false if the registry
// does not support it.
func (c *Client) LatestSchemas(ctx context.Context) (out []Schema, ok bool, err error) {
	err = c.do(ctx, http.MethodGet, "/schemas", url.Values{"latestOnly": {"true"}}, nil, &out)
	if IsNotFound(err) {
		return nil, false, nil
	}
	var e *Error
	if errors.As(err, &e) && (e.Status == http.StatusMethodNotAllowed || e.Status == http.StatusBadRequest) {
		return nil, false, nil
	}
	return out, err == nil, err
}

// Versions lists the versions of a subject.
func (c *Client) Versions(ctx context.Context, subject string) ([]int, error) {
	var out []int
	err := c.do(ctx, http.MethodGet, "/subjects/"+url.PathEscape(subject)+"/versions", nil, nil, &out)
	return out, err
}

// Compatibility returns a subject's compatibility level and whether it is
// the global default.
func (c *Client) Compatibility(ctx context.Context, subject string) (level string, global bool, err error) {
	var r struct {
		Level  string `json:"compatibilityLevel"`
		Level2 string `json:"compatibility"`
	}
	err = c.do(ctx, http.MethodGet, "/config/"+url.PathEscape(subject), nil, nil, &r)
	if IsNotFound(err) {
		global = true
		err = c.do(ctx, http.MethodGet, "/config", nil, nil, &r)
	}
	if err != nil {
		return "", false, err
	}
	level = r.Level
	if level == "" {
		level = r.Level2
	}
	return level, global, nil
}

// SetCompatibility sets a subject's compatibility level.
func (c *Client) SetCompatibility(ctx context.Context, subject, level string) error {
	return c.do(ctx, http.MethodPut, "/config/"+url.PathEscape(subject), nil, map[string]string{"compatibility": level}, nil)
}

// CheckCompatibility tests a schema against the latest version of a subject
// without registering it.
func (c *Client) CheckCompatibility(ctx context.Context, subject string, s Schema) (bool, []string, error) {
	var r struct {
		IsCompatible bool     `json:"is_compatible"`
		Messages     []string `json:"messages"`
	}
	body := map[string]any{"schema": s.Schema, "schemaType": s.Type(), "references": s.References}
	err := c.do(ctx, http.MethodPost, "/compatibility/subjects/"+url.PathEscape(subject)+"/versions/latest", url.Values{"verbose": {"true"}}, body, &r)
	if IsNotFound(err) {
		return true, []string{"subject has no versions yet"}, nil
	}
	return r.IsCompatible, r.Messages, err
}

// Register registers a new schema version under a subject.
func (c *Client) Register(ctx context.Context, subject string, s Schema) (int, error) {
	var r struct {
		ID int `json:"id"`
	}
	body := map[string]any{"schema": s.Schema, "schemaType": s.Type(), "references": s.References}
	err := c.do(ctx, http.MethodPost, "/subjects/"+url.PathEscape(subject)+"/versions", nil, body, &r)
	return r.ID, err
}

// DeleteSubject soft-deletes a subject (all versions).
func (c *Client) DeleteSubject(ctx context.Context, subject string) error {
	return c.do(ctx, http.MethodDelete, "/subjects/"+url.PathEscape(subject), nil, nil, nil)
}

// DeleteVersion soft-deletes one version of a subject.
func (c *Client) DeleteVersion(ctx context.Context, subject string, version int) error {
	return c.do(ctx, http.MethodDelete, "/subjects/"+url.PathEscape(subject)+"/versions/"+strconv.Itoa(version), nil, nil, nil)
}

// resolveRefs fetches all (transitive) references of a schema, keyed by
// reference name.
func (c *Client) resolveRefs(ctx context.Context, s *Schema, into map[string]*Schema, depth int) error {
	if depth > 32 {
		return errors.New("schema references nested too deeply")
	}
	for _, r := range s.References {
		if _, ok := into[r.Name]; ok {
			continue
		}
		rs, err := c.SubjectVersion(ctx, r.Subject, strconv.Itoa(r.Version))
		if err != nil {
			return fmt.Errorf("reference %s (%s v%d): %w", r.Name, r.Subject, r.Version, err)
		}
		into[r.Name] = rs
		if err := c.resolveRefs(ctx, rs, into, depth+1); err != nil {
			return err
		}
	}
	return nil
}
