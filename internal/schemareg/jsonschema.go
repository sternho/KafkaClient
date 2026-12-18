package schemareg

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

const jsonSchemaBase = "https://kafkaclient.invalid/schemas/"

type jsonSchemaCodec struct{ schema *jsonschema.Schema }

func compileJSONSchema(s *Schema, refs map[string]*Schema) (Codec, error) {
	c := jsonschema.NewCompiler()
	// Only in-memory resources: never fetch schemas from the network.
	c.UseLoader(noLoader{})
	add := func(name, text string) error {
		doc, err := jsonschema.UnmarshalJSON(strings.NewReader(text))
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		loc := name
		if u, err := url.Parse(name); err != nil || !u.IsAbs() {
			loc = jsonSchemaBase + name
		}
		return c.AddResource(loc, doc)
	}
	for name, r := range refs {
		if err := add(name, r.Schema); err != nil {
			return nil, fmt.Errorf("reference %w", err)
		}
	}
	if err := add("__main__.json", s.Schema); err != nil {
		return nil, err
	}
	sch, err := c.Compile(jsonSchemaBase + "__main__.json")
	if err != nil {
		return nil, fmt.Errorf("parse JSON schema: %w", err)
	}
	return &jsonSchemaCodec{schema: sch}, nil
}

type noLoader struct{}

func (noLoader) Load(u string) (any, error) {
	return nil, fmt.Errorf("schema %s is not available (only registry references are loaded)", u)
}

func (c *jsonSchemaCodec) Messages() []string { return nil }

func (c *jsonSchemaCodec) Decode(payload []byte) (string, string, error) {
	if !json.Valid(payload) {
		return string(payload), "", fmt.Errorf("payload is not valid JSON")
	}
	return string(payload), "", nil
}

func (c *jsonSchemaCodec) Encode(text, _ string) ([]byte, error) {
	inst, err := jsonschema.UnmarshalJSON(strings.NewReader(text))
	if err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	if err := c.schema.Validate(inst); err != nil {
		return nil, fmt.Errorf("does not match the JSON schema: %w", err)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, []byte(text)); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
