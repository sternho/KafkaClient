package config

import (
	"errors"
	"fmt"
	"net/url"
	"sync/atomic"

	"gopkg.in/yaml.v3"
)

// Secret is a sensitive string. It is plain in memory and encrypted in
// config.yaml (Windows DPAPI on Windows), and never sent to the browser.
type Secret string

var decryptFailures atomic.Int32

// MarshalYAML encrypts the secret.
func (s Secret) MarshalYAML() (any, error) {
	if s == "" {
		return "", nil
	}
	return encryptSecret(string(s))
}

// UnmarshalYAML decrypts the secret; a secret that cannot be decrypted on
// this machine becomes empty and is reported as a load warning.
func (s *Secret) UnmarshalYAML(n *yaml.Node) error {
	var raw string
	if err := n.Decode(&raw); err != nil {
		return err
	}
	v, err := decryptSecret(raw)
	if err != nil {
		decryptFailures.Add(1)
		*s = ""
		return nil
	}
	*s = Secret(v)
	return nil
}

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
	MechOAuthBearer = "OAUTHBEARER"
	MechAWSMSKIAM   = "AWS_MSK_IAM"
)

// OAuth configures SASL/OAUTHBEARER.
type OAuth struct {
	// Mode: "static" (a fixed token) or "clientCredentials" (fetch tokens
	// from TokenURL with the OAuth 2 client credentials grant).
	Mode         string            `yaml:"mode,omitempty" json:"mode"`
	Token        Secret            `yaml:"token,omitempty" json:"-"`
	TokenURL     string            `yaml:"tokenUrl,omitempty" json:"tokenUrl"`
	ClientID     string            `yaml:"clientId,omitempty" json:"clientId"`
	ClientSecret Secret            `yaml:"clientSecret,omitempty" json:"-"`
	Scope        string            `yaml:"scope,omitempty" json:"scope"`
	Extensions   map[string]string `yaml:"extensions,omitempty" json:"extensions"`
}

// AWS configures SASL/AWS_MSK_IAM.
type AWS struct {
	// Mode: "default" (the AWS default credential chain: environment,
	// ~/.aws profile incl. SSO, instance role) or "static" (keys below).
	Mode            string `yaml:"mode,omitempty" json:"mode"`
	Profile         string `yaml:"profile,omitempty" json:"profile"`
	AccessKeyID     string `yaml:"accessKeyId,omitempty" json:"accessKeyId"`
	SecretAccessKey Secret `yaml:"secretAccessKey,omitempty" json:"-"`
	SessionToken    Secret `yaml:"sessionToken,omitempty" json:"-"`
}

// SASL holds SASL settings.
type SASL struct {
	Mechanism string `yaml:"mechanism" json:"mechanism"`
	Username  string `yaml:"username,omitempty" json:"username"`
	Password  Secret `yaml:"password,omitempty" json:"-"`
	OAuth     OAuth  `yaml:"oauth,omitempty" json:"oauth"`
	AWS       AWS    `yaml:"aws,omitempty" json:"aws"`
}

// TLS holds TLS settings. Files may be absolute or relative to the config dir.
// PEM fields hold pasted certificate contents and take priority over files.
type TLS struct {
	CAFile             string `yaml:"caFile,omitempty" json:"caFile"`
	CertFile           string `yaml:"certFile,omitempty" json:"certFile"`
	KeyFile            string `yaml:"keyFile,omitempty" json:"keyFile"`
	CAPEM              string `yaml:"caPem,omitempty" json:"caPem"`
	CertPEM            string `yaml:"certPem,omitempty" json:"certPem"`
	KeyPEM             Secret `yaml:"keyPem,omitempty" json:"-"`
	InsecureSkipVerify bool   `yaml:"insecureSkipVerify,omitempty" json:"insecureSkipVerify"`
}

// SchemaRegistry configures a Confluent-compatible Schema Registry.
type SchemaRegistry struct {
	URL      string `yaml:"url,omitempty" json:"url"`
	Username string `yaml:"username,omitempty" json:"username"`
	Password Secret `yaml:"password,omitempty" json:"-"`
	Token    Secret `yaml:"token,omitempty" json:"-"` // bearer token, instead of username/password
	// UseClusterTLS reuses the cluster's CA and client certificate.
	UseClusterTLS      bool `yaml:"useClusterTls,omitempty" json:"useClusterTls"`
	InsecureSkipVerify bool `yaml:"insecureSkipVerify,omitempty" json:"insecureSkipVerify"`
}

// Enabled reports whether a registry is configured.
func (r *SchemaRegistry) Enabled() bool { return r.URL != "" }

// Cluster is one saved connection profile.
type Cluster struct {
	ID               string         `yaml:"id" json:"id"`
	Name             string         `yaml:"name" json:"name"`
	BootstrapServers []string       `yaml:"bootstrapServers" json:"bootstrapServers"`
	Security         string         `yaml:"security" json:"security"`
	SASL             SASL           `yaml:"sasl,omitempty" json:"sasl"`
	TLS              TLS            `yaml:"tls,omitempty" json:"tls"`
	SchemaRegistry   SchemaRegistry `yaml:"schemaRegistry,omitempty" json:"schemaRegistry"`
	ReadOnly         bool           `yaml:"readOnly,omitempty" json:"readOnly"`
	Color            string         `yaml:"color,omitempty" json:"color"`
	// MaxReadMBps caps how fast messages are read from the brokers when
	// browsing or searching; 0 means DefaultMaxReadMBps.
	MaxReadMBps int `yaml:"maxReadMBps,omitempty" json:"maxReadMBps"`
}

// Secrets returns every secret field by a stable key, for the API layer
// (which only reports whether each is set, and keeps omitted ones).
func (c *Cluster) Secrets() map[string]*Secret {
	return map[string]*Secret{
		"sasl.password":            &c.SASL.Password,
		"sasl.oauth.token":         &c.SASL.OAuth.Token,
		"sasl.oauth.clientSecret":  &c.SASL.OAuth.ClientSecret,
		"sasl.aws.secretAccessKey": &c.SASL.AWS.SecretAccessKey,
		"sasl.aws.sessionToken":    &c.SASL.AWS.SessionToken,
		"tls.keyPem":               &c.TLS.KeyPEM,
		"schemaRegistry.password":  &c.SchemaRegistry.Password,
		"schemaRegistry.token":     &c.SchemaRegistry.Token,
	}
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
			if c.SASL.Username == "" {
				return errors.New("SASL username is required")
			}
		case MechOAuthBearer:
			o := c.SASL.OAuth
			switch o.Mode {
			case "", "static":
				if o.Token == "" {
					return errors.New("OAUTHBEARER: a token is required")
				}
			case "clientCredentials":
				if o.TokenURL == "" || o.ClientID == "" {
					return errors.New("OAUTHBEARER: token URL and client ID are required")
				}
				if u, err := url.Parse(o.TokenURL); err != nil || (u.Scheme != "https" && u.Scheme != "http") {
					return errors.New("OAUTHBEARER: token URL must start with https://")
				}
			default:
				return fmt.Errorf("OAUTHBEARER: unknown mode %q", o.Mode)
			}
		case MechAWSMSKIAM:
			if c.Security != SecSASLSSL {
				return errors.New("AWS_MSK_IAM requires the SASL_SSL security protocol")
			}
			a := c.SASL.AWS
			switch a.Mode {
			case "", "default":
			case "static":
				if a.AccessKeyID == "" || a.SecretAccessKey == "" {
					return errors.New("AWS_MSK_IAM: access key ID and secret access key are required")
				}
			default:
				return fmt.Errorf("AWS_MSK_IAM: unknown mode %q", a.Mode)
			}
		default:
			return fmt.Errorf("unknown SASL mechanism %q", c.SASL.Mechanism)
		}
	}
	if r := c.SchemaRegistry; r.URL != "" {
		u, err := url.Parse(r.URL)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			return errors.New("Schema Registry URL must look like https://host:8081")
		}
	}
	return nil
}
