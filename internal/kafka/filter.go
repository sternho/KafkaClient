package kafka

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Filter is one condition on a message.
type Filter struct {
	// Field: key, value, header, any (key, value or any header value).
	Field string `json:"field"`
	// Header is the header name for Field=header; empty matches any header.
	Header string `json:"header"`
	// Op: contains, notContains, equals, notEquals, regex, notRegex,
	// jsonEquals, jsonContains, exists, notExists.
	Op string `json:"op"`
	// Path is a JSON path like user.id or items[0].name (json ops only).
	Path          string `json:"path"`
	Value         string `json:"value"`
	CaseSensitive bool   `json:"caseSensitive"`
}

// FilterSet combines filters with AND or OR.
type FilterSet struct {
	Mode    string   `json:"mode"` // and (default) / or
	Filters []Filter `json:"filters"`
}

type compiledFilter struct {
	Filter
	re    *regexp.Regexp
	value string
	path  []string
}

type matcher struct {
	or      bool
	filters []compiledFilter
}

func compileFilters(fs FilterSet) (*matcher, error) {
	m := &matcher{or: strings.EqualFold(fs.Mode, "or")}
	for i, f := range fs.Filters {
		if f.Op == "" {
			f.Op = "contains"
		}
		if f.Field == "" {
			f.Field = "value"
		}
		cf := compiledFilter{Filter: f, value: f.Value}
		if !f.CaseSensitive {
			cf.value = strings.ToLower(f.Value)
		}
		switch f.Op {
		case "regex", "notRegex":
			expr := f.Value
			if !f.CaseSensitive {
				expr = "(?i)" + expr
			}
			re, err := regexp.Compile(expr)
			if err != nil {
				return nil, fmt.Errorf("filter %d: invalid regex: %w", i+1, err)
			}
			cf.re = re
		case "jsonEquals", "jsonContains":
			if f.Path == "" {
				return nil, fmt.Errorf("filter %d: JSON path is required", i+1)
			}
			cf.path = splitPath(f.Path)
		case "contains", "notContains", "equals", "notEquals", "exists", "notExists":
		default:
			return nil, fmt.Errorf("filter %d: unknown operator %q", i+1, f.Op)
		}
		switch f.Field {
		case "key", "value", "header", "any":
		default:
			return nil, fmt.Errorf("filter %d: unknown field %q", i+1, f.Field)
		}
		m.filters = append(m.filters, cf)
	}
	return m, nil
}

// splitPath turns "a.b[0].c" or "$.a.b.0.c" into [a b 0 c].
func splitPath(p string) []string {
	p = strings.TrimPrefix(strings.TrimPrefix(p, "$"), ".")
	p = strings.NewReplacer("[", ".", "]", "").Replace(p)
	var out []string
	for _, s := range strings.Split(p, ".") {
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

// lookupPath walks decoded JSON; ok is false if the path does not exist.
func lookupPath(v any, path []string) (any, bool) {
	for _, seg := range path {
		switch t := v.(type) {
		case map[string]any:
			nv, ok := t[seg]
			if !ok {
				return nil, false
			}
			v = nv
		case []any:
			i, err := strconv.Atoi(seg)
			if err != nil || i < 0 || i >= len(t) {
				return nil, false
			}
			v = t[i]
		default:
			return nil, false
		}
	}
	return v, true
}

func jsonText(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case nil:
		return "null"
	case json.Number:
		return t.String()
	default:
		b, _ := json.Marshal(t)
		return string(b)
	}
}

// candidate is the data a filter is evaluated against.
type candidate struct {
	key, value *Decoded
	headers    []HeaderOut
	jsonParsed bool
	jsonVal    any
	jsonOK     bool
}

func (c *candidate) json() (any, bool) {
	if !c.jsonParsed {
		c.jsonParsed = true
		if c.value != nil && !c.value.Null {
			d := json.NewDecoder(strings.NewReader(c.value.Text))
			d.UseNumber()
			c.jsonOK = d.Decode(&c.jsonVal) == nil
		}
	}
	return c.jsonVal, c.jsonOK
}

func (f *compiledFilter) textMatch(s string) bool {
	if f.re != nil {
		return f.re.MatchString(s)
	}
	if !f.CaseSensitive {
		s = strings.ToLower(s)
	}
	switch f.Op {
	case "contains", "notContains", "jsonContains":
		return strings.Contains(s, f.value)
	case "equals", "notEquals", "jsonEquals":
		return s == f.value
	}
	return false
}

func negated(op string) bool {
	return op == "notContains" || op == "notEquals" || op == "notRegex" || op == "notExists"
}

// texts returns the strings a filter's field refers to; ok=false means
// the field is absent (null key/value, no such header).
func (f *compiledFilter) texts(c *candidate) []string {
	var out []string
	addHeaders := func(name string) {
		for _, h := range c.headers {
			if name == "" || h.Key == name {
				out = append(out, h.Value)
			}
		}
	}
	switch f.Field {
	case "key":
		if !c.key.Null {
			out = append(out, c.key.Text)
		}
	case "value":
		if !c.value.Null {
			out = append(out, c.value.Text)
		}
	case "header":
		addHeaders(f.Header)
	case "any":
		if !c.key.Null {
			out = append(out, c.key.Text)
		}
		if !c.value.Null {
			out = append(out, c.value.Text)
		}
		addHeaders("")
		for _, h := range c.headers {
			out = append(out, h.Key)
		}
	}
	return out
}

func (f *compiledFilter) match(c *candidate) bool {
	switch f.Op {
	case "exists", "notExists":
		found := len(f.texts(c)) > 0
		if f.Field == "header" {
			found = false
			for _, h := range c.headers {
				if f.Header == "" || h.Key == f.Header {
					found = true
				}
			}
		}
		return found != (f.Op == "notExists")
	case "jsonEquals", "jsonContains":
		v, ok := c.json()
		if !ok {
			return false
		}
		got, ok := lookupPath(v, f.path)
		if !ok {
			return false
		}
		return f.textMatch(jsonText(got))
	}
	any := false
	for _, s := range f.texts(c) {
		if f.textMatch(s) {
			any = true
			break
		}
	}
	return any != negated(f.Op)
}

func (m *matcher) match(c *candidate) bool {
	if len(m.filters) == 0 {
		return true
	}
	for i := range m.filters {
		ok := m.filters[i].match(c)
		if m.or && ok {
			return true
		}
		if !m.or && !ok {
			return false
		}
	}
	return !m.or
}

// exactKey returns the key value if the filters force an exact,
// case-sensitive key match (so only one partition needs to be scanned).
func (m *matcher) exactKey() (string, bool) {
	if m.or && len(m.filters) > 1 {
		return "", false
	}
	for _, f := range m.filters {
		if f.Field == "key" && f.Op == "equals" && f.CaseSensitive {
			return f.Value, true
		}
	}
	return "", false
}
