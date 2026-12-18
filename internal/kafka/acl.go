package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// ACL is one access control entry.
type ACL struct {
	ResourceType string `json:"resourceType"` // TOPIC, GROUP, CLUSTER, TRANSACTIONAL_ID, DELEGATION_TOKEN, USER
	ResourceName string `json:"resourceName"`
	PatternType  string `json:"patternType"` // LITERAL, PREFIXED
	Principal    string `json:"principal"`   // e.g. User:alice
	Host         string `json:"host"`        // * for any
	Operation    string `json:"operation"`   // READ, WRITE, ...
	Permission   string `json:"permission"`  // ALLOW, DENY
}

// ErrNoAuthorizer is returned when the cluster has no ACL authorizer.
var ErrNoAuthorizer = errors.New("ACLs are not enabled on this cluster (no authorizer is configured on the brokers)")

func aclErr(code int16, msg *string) error {
	err := kerr.ErrorForCode(code)
	if err == nil {
		return nil
	}
	if errors.Is(err, kerr.SecurityDisabled) {
		return ErrNoAuthorizer
	}
	if msg != nil && *msg != "" {
		return fmt.Errorf("%w: %s", err, *msg)
	}
	return err
}

func upper(s fmt.Stringer) string { return strings.ToUpper(s.String()) }

// ListACLs returns every ACL in the cluster.
func (c *Conn) ListACLs(ctx context.Context) ([]ACL, error) {
	req := kmsg.NewPtrDescribeACLsRequest()
	req.ResourceType = kmsg.ACLResourceTypeAny
	req.ResourcePatternType = kmsg.ACLResourcePatternTypeAny
	req.Operation = kmsg.ACLOperationAny
	req.PermissionType = kmsg.ACLPermissionTypeAny
	resp, err := req.RequestWith(ctx, c.Client)
	if err != nil {
		return nil, err
	}
	if err := aclErr(resp.ErrorCode, resp.ErrorMessage); err != nil {
		return nil, err
	}
	out := []ACL{}
	for _, r := range resp.Resources {
		for _, a := range r.ACLs {
			out = append(out, ACL{
				ResourceType: upper(r.ResourceType), ResourceName: r.ResourceName, PatternType: upper(r.ResourcePatternType),
				Principal: a.Principal, Host: a.Host, Operation: upper(a.Operation), Permission: upper(a.PermissionType),
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.ResourceType != b.ResourceType {
			return a.ResourceType < b.ResourceType
		}
		if a.ResourceName != b.ResourceName {
			return a.ResourceName < b.ResourceName
		}
		if a.Principal != b.Principal {
			return a.Principal < b.Principal
		}
		return a.Operation < b.Operation
	})
	return out, nil
}

type parsedACL struct {
	rt   kmsg.ACLResourceType
	pt   kmsg.ACLResourcePatternType
	op   kmsg.ACLOperation
	perm kmsg.ACLPermissionType
}

func parseACL(a ACL) (parsedACL, error) {
	var p parsedACL
	var err error
	if p.rt, err = kmsg.ParseACLResourceType(a.ResourceType); err != nil || p.rt <= kmsg.ACLResourceTypeAny {
		return p, fmt.Errorf("invalid resource type %q", a.ResourceType)
	}
	if a.PatternType == "" {
		a.PatternType = "LITERAL"
	}
	if p.pt, err = kmsg.ParseACLResourcePatternType(a.PatternType); err != nil || (p.pt != kmsg.ACLResourcePatternTypeLiteral && p.pt != kmsg.ACLResourcePatternTypePrefixed) {
		return p, fmt.Errorf("pattern type must be LITERAL or PREFIXED")
	}
	if p.op, err = kmsg.ParseACLOperation(a.Operation); err != nil || p.op <= kmsg.ACLOperationAny {
		return p, fmt.Errorf("invalid operation %q", a.Operation)
	}
	if p.perm, err = kmsg.ParseACLPermissionType(a.Permission); err != nil || p.perm <= kmsg.ACLPermissionTypeAny {
		return p, fmt.Errorf("permission must be ALLOW or DENY")
	}
	if !strings.Contains(a.Principal, ":") {
		return p, errors.New(`principal must look like "User:alice"`)
	}
	if a.ResourceName == "" {
		return p, errors.New("resource name is required (use kafka-cluster for the cluster resource)")
	}
	if a.Host == "" {
		return p, errors.New("host is required (use * for any host)")
	}
	return p, nil
}

// CreateACL creates one ACL.
func (c *Conn) CreateACL(ctx context.Context, a ACL) error {
	if err := c.CheckWritable(); err != nil {
		return err
	}
	p, err := parseACL(a)
	if err != nil {
		return err
	}
	req := kmsg.NewPtrCreateACLsRequest()
	cr := kmsg.NewCreateACLsRequestCreation()
	cr.ResourceType, cr.ResourceName, cr.ResourcePatternType = p.rt, a.ResourceName, p.pt
	cr.Principal, cr.Host, cr.Operation, cr.PermissionType = a.Principal, a.Host, p.op, p.perm
	req.Creations = append(req.Creations, cr)
	resp, err := req.RequestWith(ctx, c.Client)
	if err != nil {
		return err
	}
	for _, r := range resp.Results {
		if err := aclErr(r.ErrorCode, r.ErrorMessage); err != nil {
			return err
		}
	}
	return nil
}

// DeleteACL deletes exactly one ACL (every field must match).
func (c *Conn) DeleteACL(ctx context.Context, a ACL) (int, error) {
	if err := c.CheckWritable(); err != nil {
		return 0, err
	}
	p, err := parseACL(a)
	if err != nil {
		return 0, err
	}
	req := kmsg.NewPtrDeleteACLsRequest()
	f := kmsg.NewDeleteACLsRequestFilter()
	f.ResourceType, f.ResourceName, f.ResourcePatternType = p.rt, &a.ResourceName, p.pt
	f.Principal, f.Host, f.Operation, f.PermissionType = &a.Principal, &a.Host, p.op, p.perm
	req.Filters = append(req.Filters, f)
	resp, err := req.RequestWith(ctx, c.Client)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, r := range resp.Results {
		if err := aclErr(r.ErrorCode, r.ErrorMessage); err != nil {
			return 0, err
		}
		n += len(r.MatchingACLs)
	}
	return n, nil
}

// BrokerConfigs returns a broker's configuration (read-only in this app:
// broker settings affect every client, so they are not editable here).
func (c *Conn) BrokerConfigs(ctx context.Context, broker int32) ([]ConfigEntry, error) {
	rcs, err := c.Admin.DescribeBrokerConfigs(ctx, broker)
	if err != nil {
		return nil, err
	}
	if len(rcs) == 0 {
		return nil, fmt.Errorf("broker %d returned no configs", broker)
	}
	rc := rcs[0]
	if rc.Err != nil {
		return nil, rc.Err
	}
	out := make([]ConfigEntry, 0, len(rc.Configs))
	for _, cf := range rc.Configs {
		src := cf.Source.String()
		e := ConfigEntry{Name: cf.Key, Value: cf.Value, Sensitive: cf.Sensitive, Source: src,
			IsDefault: src == "DEFAULT_CONFIG"}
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
