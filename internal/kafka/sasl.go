package kafka

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/twmb/franz-go/pkg/sasl"
	kaws "github.com/twmb/franz-go/pkg/sasl/aws"
	"github.com/twmb/franz-go/pkg/sasl/oauth"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"

	"github.com/sternho/kafkaclient/internal/config"
)

func saslMechanism(s config.SASL) (sasl.Mechanism, error) {
	switch s.Mechanism {
	case config.MechPlain:
		return plain.Auth{User: s.Username, Pass: string(s.Password)}.AsMechanism(), nil
	case config.MechScramSHA256:
		return scram.Auth{User: s.Username, Pass: string(s.Password)}.AsSha256Mechanism(), nil
	case config.MechScramSHA512:
		return scram.Auth{User: s.Username, Pass: string(s.Password)}.AsSha512Mechanism(), nil
	case config.MechOAuthBearer:
		return oauthMechanism(s.OAuth), nil
	case config.MechAWSMSKIAM:
		return awsMechanism(s.AWS)
	}
	return nil, fmt.Errorf("unsupported SASL mechanism %q", s.Mechanism)
}

func oauthMechanism(o config.OAuth) sasl.Mechanism {
	ext := o.Extensions
	if o.Mode == "clientCredentials" {
		cc := clientcredentials.Config{
			ClientID:     o.ClientID,
			ClientSecret: string(o.ClientSecret),
			TokenURL:     o.TokenURL,
			Scopes:       strings.Fields(o.Scope),
		}
		hc := &http.Client{Timeout: 15 * time.Second}
		// The token source caches the token until shortly before it
		// expires, so the identity provider is asked only when needed.
		ts := cc.TokenSource(context.WithValue(context.Background(), oauth2.HTTPClient, hc))
		return oauth.Oauth(func(context.Context) (oauth.Auth, error) {
			tok, err := ts.Token()
			if err != nil {
				return oauth.Auth{}, fmt.Errorf("OAUTHBEARER token: %w", err)
			}
			return oauth.Auth{Token: tok.AccessToken, Extensions: ext}, nil
		})
	}
	token := string(o.Token)
	return oauth.Oauth(func(context.Context) (oauth.Auth, error) {
		return oauth.Auth{Token: token, Extensions: ext}, nil
	})
}

func awsMechanism(a config.AWS) (sasl.Mechanism, error) {
	if a.Mode == "static" {
		auth := kaws.Auth{AccessKey: a.AccessKeyID, SecretKey: string(a.SecretAccessKey), SessionToken: string(a.SessionToken), UserAgent: "kafkaclient-ui"}
		return kaws.ManagedStreamingIAM(func(context.Context) (kaws.Auth, error) { return auth, nil }), nil
	}
	// Default credential chain: environment variables, ~/.aws/config and
	// credentials (including SSO profiles), then an instance/container role.
	var opts []func(*awsconfig.LoadOptions) error
	if a.Profile != "" {
		opts = append(opts, awsconfig.WithSharedConfigProfile(a.Profile))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("AWS credentials: %w", err)
	}
	creds := cfg.Credentials // cached; refreshed before expiry
	return kaws.ManagedStreamingIAM(func(ctx context.Context) (kaws.Auth, error) {
		v, err := creds.Retrieve(ctx)
		if err != nil {
			return kaws.Auth{}, fmt.Errorf("AWS credentials: %w", err)
		}
		return kaws.Auth{AccessKey: v.AccessKeyID, SecretKey: v.SecretAccessKey, SessionToken: v.SessionToken, UserAgent: "kafkaclient-ui"}, nil
	}), nil
}
