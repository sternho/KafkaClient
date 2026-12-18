// Package config stores cluster profiles and message templates in a YAML file
// that lives next to the executable, so the whole app stays portable.
package config

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

// Security protocols, named as in Kafka's security.protocol setting.
const (
	SecPlaintext     = "PLAINTEXT"
	SecSSL           = "SSL"
	SecSASLPlaintext = "SASL_PLAINTEXT"
	SecSASLSSL       = "SASL_SSL"
)

// SASL mechanisms supported.
const (
	MechPlain       = "PLAIN"
	MechScramSHA256 = "SCRAM-SHA-256"
	MechScramSHA512 = "SCRAM-SHA-512"
)

// SASL holds SASL credentials. Password is stored encrypted on disk.
type SASL struct {
	Mechanism string `yaml:"mechanism" json:"mechanism"`
	Username  string `yaml:"username" json:"username"`
	// Password is the plain password in memory; on disk it is EncPassword.
	Password    string `yaml:"-" json:"-"`
	EncPassword string `yaml:"password,omitempty" json:"-"`
}

// TLS holds TLS settings. Files may be absolute or relative to the config dir.
// PEM fields hold pasted certificate contents and take priority over files.
type TLS struct {
	CAFile             string `yaml:"caFile,omitempty" json:"caFile"`
	CertFile           string `yaml:"certFile,omitempty" json:"certFile"`
	KeyFile            string `yaml:"keyFile,omitempty" json:"keyFile"`
	CAPEM              string `yaml:"caPem,omitempty" json:"caPem"`
	CertPEM            string `yaml:"certPem,omitempty" json:"certPem"`
	KeyPEM             string `yaml:"-" json:"-"`
	EncKeyPEM          string `yaml:"keyPem,omitempty" json:"-"`
	InsecureSkipVerify bool   `yaml:"insecureSkipVerify,omitempty" json:"insecureSkipVerify"`
}

// Cluster is one saved connection profile.
type Cluster struct {
	ID               string   `yaml:"id" json:"id"`
	Name             string   `yaml:"name" json:"name"`
	BootstrapServers []string `yaml:"bootstrapServers" json:"bootstrapServers"`
	Security         string   `yaml:"security" json:"security"`
	SASL             SASL     `yaml:"sasl,omitempty" json:"sasl"`
	TLS              TLS      `yaml:"tls,omitempty" json:"tls"`
	ReadOnly         bool     `yaml:"readOnly,omitempty" json:"readOnly"`
	Color            string   `yaml:"color,omitempty" json:"color"`
	// MaxReadMBps caps how fast messages are read from the brokers when
	// browsing or searching; 0 means DefaultMaxReadMBps.
	MaxReadMBps int `yaml:"maxReadMBps,omitempty" json:"maxReadMBps"`
}

// DefaultMaxReadMBps is the read-speed cap used when none is configured.
const DefaultMaxReadMBps = 10

// ReadBytesPerSec returns the effective read-speed cap in bytes per second.
func (c *Cluster) ReadBytesPerSec() float64 {
	mb := c.MaxReadMBps
	if mb <= 0 {
		mb = DefaultMaxReadMBps
	}
	return float64(mb) * 1024 * 1024
}

// UsesTLS reports whether the connection is encrypted.
func (c *Cluster) UsesTLS() bool { return c.Security == SecSSL || c.Security == SecSASLSSL }

// UsesSASL reports whether the connection authenticates with SASL.
func (c *Cluster) UsesSASL() bool {
	return c.Security == SecSASLPlaintext || c.Security == SecSASLSSL
}

// Validate checks that a profile is usable.
func (c *Cluster) Validate() error {
	if c.Name == "" {
		return errors.New("name is required")
	}
	if len(c.BootstrapServers) == 0 {
		return errors.New("at least one bootstrap server is required")
	}
	switch c.Security {
	case SecPlaintext, SecSSL, SecSASLPlaintext, SecSASLSSL:
	case "":
		c.Security = SecPlaintext
	default:
		return fmt.Errorf("unknown security protocol %q", c.Security)
	}
	if c.MaxReadMBps < 0 || c.MaxReadMBps > 200 {
		return errors.New("max read speed must be between 1 and 200 MB/s")
	}
	if c.UsesSASL() {
		switch c.SASL.Mechanism {
		case MechPlain, MechScramSHA256, MechScramSHA512:
		default:
			return fmt.Errorf("unknown SASL mechanism %q", c.SASL.Mechanism)
		}
		if c.SASL.Username == "" {
			return errors.New("SASL username is required")
		}
	}
	return nil
}

// Header is a message header in a template.
type Header struct {
	Key   string `yaml:"key" json:"key"`
	Value string `yaml:"value" json:"value"`
}

// Template is a saved message for the producer.
type Template struct {
	ID          string   `yaml:"id" json:"id"`
	Name        string   `yaml:"name" json:"name"`
	Topic       string   `yaml:"topic,omitempty" json:"topic"`
	Key         string   `yaml:"key,omitempty" json:"key"`
	KeyFormat   string   `yaml:"keyFormat,omitempty" json:"keyFormat"`
	Value       string   `yaml:"value,omitempty" json:"value"`
	ValueFormat string   `yaml:"valueFormat,omitempty" json:"valueFormat"`
	Headers     []Header `yaml:"headers,omitempty" json:"headers"`
}

type fileData struct {
	// ClientID is this installation's Kafka client.id, generated once and
	// kept, so it is stable for quotas but never shared with other apps.
	ClientID  string     `yaml:"clientId"`
	Clusters  []Cluster  `yaml:"clusters"`
	Templates []Template `yaml:"templates"`
}

// ClientIDPrefix starts every generated client id.
const ClientIDPrefix = "kafkaclient-ui-"

// NewClientID returns "kafkaclient-ui-" plus 16 random hex digits (64 bits),
// so it cannot collide with the client.id of any other application.
func NewClientID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return ClientIDPrefix + hex.EncodeToString(b)
}

// validClientID reports whether id is a generated client id.
func validClientID(id string) bool {
	if !strings.HasPrefix(id, ClientIDPrefix) || len(id) != len(ClientIDPrefix)+16 {
		return false
	}
	_, err := hex.DecodeString(strings.TrimPrefix(id, ClientIDPrefix))
	return err == nil
}

// Store is a concurrency-safe, file-backed config store.
type Store struct {
	mu   sync.RWMutex
	path string
	data fileData
	// Warnings collects problems found at load time, e.g. passwords that
	// could not be decrypted on this machine.
	Warnings []string
}

// DefaultPath returns config.yaml next to the running executable.
func DefaultPath() string {
	exe, err := os.Executable()
	if err != nil {
		return "config.yaml"
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	return filepath.Join(filepath.Dir(exe), "config.yaml")
}

// Load reads the config file; a missing file is an empty config.
func Load(path string) (*Store, error) {
	s := &Store{path: path}
	b, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err == nil {
		if err := yaml.Unmarshal(b, &s.data); err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
	}
	if !validClientID(s.data.ClientID) {
		// First run, or a hand-edited id: generate a unique one and keep it.
		s.data.ClientID = NewClientID()
		if err := s.saveLocked(); err != nil {
			s.Warnings = append(s.Warnings, fmt.Sprintf("cannot write %s: %v (settings will not be saved)", path, err))
		}
	}
	for i := range s.data.Clusters {
		c := &s.data.Clusters[i]
		if c.SASL.EncPassword != "" {
			p, err := decryptSecret(c.SASL.EncPassword)
			if err != nil {
				s.Warnings = append(s.Warnings, fmt.Sprintf("cluster %q: cannot decrypt SASL password (%v); please enter it again", c.Name, err))
			}
			c.SASL.Password = p
		}
		if c.TLS.EncKeyPEM != "" {
			k, err := decryptSecret(c.TLS.EncKeyPEM)
			if err != nil {
				s.Warnings = append(s.Warnings, fmt.Sprintf("cluster %q: cannot decrypt TLS private key (%v); please enter it again", c.Name, err))
			}
			c.TLS.KeyPEM = k
		}
	}
	return s, nil
}

// ClientID is the Kafka client.id used for every connection.
func (s *Store) ClientID() string { return s.data.ClientID }

// Dir is the directory relative file paths are resolved against.
func (s *Store) Dir() string { return filepath.Dir(s.path) }

// Path is the config file path.
func (s *Store) Path() string { return s.path }

// ResolvePath makes a relative path absolute against the config dir.
func (s *Store) ResolvePath(p string) string {
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(s.Dir(), p)
}

func (s *Store) saveLocked() error {
	out := fileData{ClientID: s.data.ClientID, Templates: s.data.Templates}
	for _, c := range s.data.Clusters {
		c.SASL.EncPassword = ""
		if c.SASL.Password != "" {
			enc, err := encryptSecret(c.SASL.Password)
			if err != nil {
				return fmt.Errorf("encrypt password: %w", err)
			}
			c.SASL.EncPassword = enc
		}
		c.TLS.EncKeyPEM = ""
		if c.TLS.KeyPEM != "" {
			enc, err := encryptSecret(c.TLS.KeyPEM)
			if err != nil {
				return fmt.Errorf("encrypt key: %w", err)
			}
			c.TLS.EncKeyPEM = enc
		}
		out.Clusters = append(out.Clusters, c)
	}
	b, err := yaml.Marshal(&out)
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

// NewID returns a random id.
func NewID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Clusters returns a copy of all clusters.
func (s *Store) Clusters() []Cluster {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]Cluster(nil), s.data.Clusters...)
}

// Cluster returns a cluster by id.
func (s *Store) Cluster(id string) (Cluster, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, c := range s.data.Clusters {
		if c.ID == id {
			return c, true
		}
	}
	return Cluster{}, false
}

// SaveCluster inserts (empty id) or replaces a cluster and writes the file.
func (s *Store) SaveCluster(c Cluster) (Cluster, error) {
	if err := c.Validate(); err != nil {
		return Cluster{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.ID == "" {
		c.ID = NewID()
		s.data.Clusters = append(s.data.Clusters, c)
	} else {
		found := false
		for i := range s.data.Clusters {
			if s.data.Clusters[i].ID == c.ID {
				s.data.Clusters[i] = c
				found = true
				break
			}
		}
		if !found {
			return Cluster{}, fmt.Errorf("cluster %s not found", c.ID)
		}
	}
	return c, s.saveLocked()
}

// DeleteCluster removes a cluster.
func (s *Store) DeleteCluster(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.data.Clusters {
		if s.data.Clusters[i].ID == id {
			s.data.Clusters = append(s.data.Clusters[:i], s.data.Clusters[i+1:]...)
			return s.saveLocked()
		}
	}
	return fmt.Errorf("cluster %s not found", id)
}

// Templates returns all templates.
func (s *Store) Templates() []Template {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]Template(nil), s.data.Templates...)
}

// SaveTemplate inserts or replaces a template.
func (s *Store) SaveTemplate(t Template) (Template, error) {
	if t.Name == "" {
		return Template{}, errors.New("template name is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.ID == "" {
		t.ID = NewID()
		s.data.Templates = append(s.data.Templates, t)
	} else {
		found := false
		for i := range s.data.Templates {
			if s.data.Templates[i].ID == t.ID {
				s.data.Templates[i] = t
				found = true
			}
		}
		if !found {
			return Template{}, fmt.Errorf("template %s not found", t.ID)
		}
	}
	return t, s.saveLocked()
}

// DeleteTemplate removes a template.
func (s *Store) DeleteTemplate(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.data.Templates {
		if s.data.Templates[i].ID == id {
			s.data.Templates = append(s.data.Templates[:i], s.data.Templates[i+1:]...)
			return s.saveLocked()
		}
	}
	return fmt.Errorf("template %s not found", id)
}
