// Package kafka wraps franz-go with the operations the UI needs.
package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"sync"
	"time"

	"github.com/sternho/kafkaclient/internal/config"
	"github.com/sternho/kafkaclient/internal/schemareg"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// ErrReadOnly is returned for write operations on a read-only cluster.
var ErrReadOnly = errors.New("cluster is in read-only mode")

// Env is what every connection needs besides the cluster profile.
type Env struct {
	ClientID string              // Kafka client.id, unique to this install
	Resolve  func(string) string // maps relative certificate paths
}

// BaseOpts builds the connection options for a profile.
func BaseOpts(c config.Cluster, env Env) ([]kgo.Opt, error) {
	if env.ClientID == "" {
		return nil, errors.New("client id is required")
	}
	resolve := env.Resolve
	if resolve == nil {
		resolve = func(s string) string { return s }
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(c.BootstrapServers...),
		kgo.ClientID(env.ClientID),
		kgo.SoftwareNameAndVersion("kafkaclient-ui", "1"),
		kgo.DialTimeout(10 * time.Second),
		kgo.RequestRetries(2),
		kgo.RetryTimeout(15 * time.Second),
	}
	if c.UsesTLS() {
		tc, err := tlsConfig(c.TLS, resolve)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.DialTLSConfig(tc))
	}
	if c.UsesSASL() {
		m, err := saslMechanism(c.SASL)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.SASL(m))
	}
	return opts, nil
}

func readPEM(pem, file string, resolve func(string) string) ([]byte, error) {
	if pem != "" {
		return []byte(pem), nil
	}
	if file == "" {
		return nil, nil
	}
	b, err := os.ReadFile(resolve(file))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", file, err)
	}
	return b, nil
}

func tlsConfig(t config.TLS, resolve func(string) string) (*tls.Config, error) {
	tc := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: t.InsecureSkipVerify} //nolint:gosec // user opt-in
	ca, err := readPEM(t.CAPEM, t.CAFile, resolve)
	if err != nil {
		return nil, err
	}
	if ca != nil {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(ca) {
			return nil, errors.New("CA certificate: no valid PEM certificates found")
		}
		tc.RootCAs = pool
	}
	cert, err := readPEM(t.CertPEM, t.CertFile, resolve)
	if err != nil {
		return nil, err
	}
	key, err := readPEM(string(t.KeyPEM), t.KeyFile, resolve)
	if err != nil {
		return nil, err
	}
	if (cert == nil) != (key == nil) {
		return nil, errors.New("client certificate and key must both be set")
	}
	if cert != nil {
		pair, err := tls.X509KeyPair(cert, key)
		if err != nil {
			return nil, fmt.Errorf("client certificate: %w", err)
		}
		tc.Certificates = []tls.Certificate{pair}
	}
	return tc, nil
}

// manualPartitionKey marks a record whose Partition field must be honoured.
type manualPartitionKey struct{}

// WithManualPartition returns a context that tells the partitioner to keep
// the record's Partition.
func WithManualPartition(ctx context.Context) context.Context {
	return context.WithValue(ctx, manualPartitionKey{}, true)
}

// uiPartitioner sends a record to its explicit partition when asked to,
// otherwise hashes the key with murmur2 like the Java client's default
// partitioner, and spreads keyless records randomly.
func uiPartitioner() kgo.Partitioner {
	return kgo.BasicConsistentPartitioner(func(string) func(*kgo.Record, int) int {
		return func(r *kgo.Record, n int) int {
			if r.Context != nil {
				if v, _ := r.Context.Value(manualPartitionKey{}).(bool); v {
					return int(r.Partition)
				}
			}
			if r.Key != nil {
				return KeyPartition(r.Key, n)
			}
			return rand.IntN(n)
		}
	})
}

// MaxConsumeSessions is how many browse/search sessions may read from one
// cluster at the same time, to bound connections and load on the brokers.
const MaxConsumeSessions = 3

// ErrTooManySessions is returned when MaxConsumeSessions are already running.
var ErrTooManySessions = fmt.Errorf("already %d message searches running on this cluster; stop one first (e.g. in another browser tab)", MaxConsumeSessions)

// Conn is a cached client for one cluster.
type Conn struct {
	Cluster config.Cluster
	Client  *kgo.Client
	Admin   *kadm.Client
	// Registry is the Schema Registry client, nil if none is configured.
	Registry *schemareg.Client
	opts     []kgo.Opt
	slots    chan struct{}
}

// acquireSession reserves a consume slot; call the returned func to free it.
func (c *Conn) acquireSession() (func(), error) {
	select {
	case c.slots <- struct{}{}:
		return func() { <-c.slots }, nil
	default:
		return nil, ErrTooManySessions
	}
}

// NewConsumer creates a dedicated client with extra options, for consuming.
func (c *Conn) NewConsumer(extra ...kgo.Opt) (*kgo.Client, error) {
	return kgo.NewClient(append(append([]kgo.Opt{}, c.opts...), extra...)...)
}

// CheckWritable fails if the cluster is read-only.
func (c *Conn) CheckWritable() error {
	if c.Cluster.ReadOnly {
		return ErrReadOnly
	}
	return nil
}

// Open creates a connection for a profile (does not contact the brokers).
func Open(c config.Cluster, env Env) (*Conn, error) {
	opts, err := BaseOpts(c, env)
	if err != nil {
		return nil, err
	}
	cl, err := kgo.NewClient(append(append([]kgo.Opt{}, opts...),
		kgo.RecordPartitioner(uiPartitioner()),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
	)...)
	if err != nil {
		return nil, err
	}
	conn := &Conn{Cluster: c, Client: cl, Admin: kadm.NewClient(cl), opts: opts, slots: make(chan struct{}, MaxConsumeSessions)}
	if c.SchemaRegistry.Enabled() {
		reg, err := newRegistry(c, env)
		if err != nil {
			cl.Close()
			return nil, err
		}
		conn.Registry = reg
	}
	return conn, nil
}

// ErrNoRegistry is returned when a cluster has no Schema Registry.
var ErrNoRegistry = errors.New("no Schema Registry is configured for this cluster (edit the cluster to add one)")

func newRegistry(c config.Cluster, env Env) (*schemareg.Client, error) {
	r := c.SchemaRegistry
	resolve := env.Resolve
	if resolve == nil {
		resolve = func(s string) string { return s }
	}
	var tc *tls.Config
	if r.UseClusterTLS {
		t := c.TLS
		t.InsecureSkipVerify = t.InsecureSkipVerify || r.InsecureSkipVerify
		var err error
		if tc, err = tlsConfig(t, resolve); err != nil {
			return nil, fmt.Errorf("schema registry TLS: %w", err)
		}
	} else if r.InsecureSkipVerify {
		tc = &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true} //nolint:gosec // user opt-in
	}
	return schemareg.New(schemareg.Config{URL: r.URL, Username: r.Username, Password: string(r.Password), Token: string(r.Token), TLS: tc})
}

// Close closes the client.
func (c *Conn) Close() { c.Client.Close() }

// Manager caches one Conn per cluster id.
type Manager struct {
	mu    sync.Mutex
	store *config.Store
	conns map[string]*Conn
}

// NewManager returns a manager backed by a store.
func NewManager(store *config.Store) *Manager {
	return &Manager{store: store, conns: map[string]*Conn{}}
}

// Get returns (opening if needed) the connection for a cluster.
func (m *Manager) Get(id string) (*Conn, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.conns[id]; ok {
		return c, nil
	}
	cl, ok := m.store.Cluster(id)
	if !ok {
		return nil, fmt.Errorf("cluster %s not found", id)
	}
	c, err := Open(cl, m.Env())
	if err != nil {
		return nil, err
	}
	m.conns[id] = c
	return c, nil
}

// Env returns the connection environment from the store.
func (m *Manager) Env() Env {
	return Env{ClientID: m.store.ClientID(), Resolve: m.store.ResolvePath}
}

// Invalidate closes a cached connection, e.g. after its profile changed.
func (m *Manager) Invalidate(id string) {
	m.mu.Lock()
	c, ok := m.conns[id]
	delete(m.conns, id)
	m.mu.Unlock()
	if ok {
		go c.Close()
	}
}

// CloseAll closes every connection.
func (m *Manager) CloseAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, c := range m.conns {
		c.Close()
		delete(m.conns, id)
	}
}

// TestResult is the outcome of a connection test.
type TestResult struct {
	OK        bool   `json:"ok"`
	Error     string `json:"error,omitempty"`
	Brokers   int    `json:"brokers"`
	ClusterID string `json:"clusterId"`
	Version   string `json:"version"`
	LatencyMs int64  `json:"latencyMs"`
	// SchemaRegistry is set when the profile has a registry configured.
	SchemaRegistry *RegistryTest `json:"schemaRegistry,omitempty"`
}

// RegistryTest is the outcome of a Schema Registry connection test.
type RegistryTest struct {
	OK       bool   `json:"ok"`
	Error    string `json:"error,omitempty"`
	Subjects int    `json:"subjects"`
}

// Test connects with a profile and fetches metadata.
func Test(ctx context.Context, c config.Cluster, env Env) TestResult {
	start := time.Now()
	conn, err := Open(c, env)
	if err != nil {
		return TestResult{Error: err.Error()}
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	md, err := conn.Admin.BrokerMetadata(ctx)
	if err != nil {
		return TestResult{Error: friendlyError(err)}
	}
	res := TestResult{OK: true, Brokers: len(md.Brokers), ClusterID: md.Cluster, LatencyMs: time.Since(start).Milliseconds()}
	if conn.Registry != nil {
		rt := &RegistryTest{}
		if subs, err := conn.Registry.Subjects(ctx); err != nil {
			rt.Error = err.Error()
		} else {
			rt.OK, rt.Subjects = true, len(subs)
		}
		res.SchemaRegistry = rt
	}
	if v, err := conn.Admin.ApiVersions(ctx); err == nil {
		for _, b := range v.Sorted() {
			if b.Err == nil {
				res.Version = b.VersionGuess()
				break
			}
		}
	}
	return res
}

// friendlyError adds hints to common connection errors.
func friendlyError(err error) string {
	msg := err.Error()
	var netErr net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()):
		return msg + " (timed out: check the bootstrap servers, firewall/VPN, and whether the security protocol matches the broker listener)"
	case errors.As(err, new(*tls.CertificateVerificationError)), errors.As(err, new(x509.UnknownAuthorityError)):
		return msg + " (TLS certificate not trusted: set the CA certificate, or enable skip verify for testing)"
	}
	return msg
}

// FriendlyError is exported for API handlers.
func FriendlyError(err error) string { return friendlyError(err) }
