package bus

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const contracts = "../../../contracts/"

func readJSON(t *testing.T, path string, into any) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

func TestTopologyMatchesContract(t *testing.T) {
	var want struct {
		Queues          map[string]map[string]any `json:"queues"`
		FanoutExchanges []string                  `json:"fanout_exchanges"`
	}
	readJSON(t, contracts+"topology.json", &want)
	raw, _ := json.Marshal(Queues)
	var got map[string]map[string]any
	_ = json.Unmarshal(raw, &got)
	if !reflect.DeepEqual(got, want.Queues) {
		t.Errorf("queues\n got %v\nwant %v", got, want.Queues)
	}
	if !reflect.DeepEqual(FanoutExchanges, want.FanoutExchanges) {
		t.Errorf("exchanges: got %v, want %v", FanoutExchanges, want.FanoutExchanges)
	}
}

// Every example is valid, and survives a round trip through our structs unchanged.
func TestExamplesMatchSchemasAndStructs(t *testing.T) {
	for prefix, blank := range map[string]func() any{
		"job": func() any { return &Job{} }, "event": func() any { return &Event{} },
	} {
		var schema map[string]any
		readJSON(t, contracts+prefix+".schema.json", &schema)
		files, _ := filepath.Glob(contracts + "examples/" + prefix + ".*.json")
		if len(files) == 0 {
			t.Fatalf("no %s examples", prefix)
		}
		for _, file := range files {
			var example, back any
			readJSON(t, file, &example)
			if err := validate(schema, schema, example); err != nil {
				t.Errorf("%s: %v", file, err)
			}
			msg := blank()
			readJSON(t, file, msg)
			raw, _ := json.Marshal(msg)
			_ = json.Unmarshal(raw, &back)
			if !reflect.DeepEqual(example, back) {
				t.Errorf("%s: became %s", file, raw)
			}
		}
	}
}

func TestSchemaRefusesWrongPayload(t *testing.T) {
	var schema, example map[string]any
	readJSON(t, contracts+"event.schema.json", &schema)
	readJSON(t, contracts+"examples/event.job.done.json", &example)
	delete(example["payload"].(map[string]any), "duration_ms")
	if validate(schema, schema, example) == nil {
		t.Error("a job.done without a duration passed")
	}
}

// validate covers the part of JSON Schema that contracts/ uses, and fails on any other keyword.
func validate(root, schema map[string]any, v any) error {
	object, _ := v.(map[string]any)
	for word, arg := range schema {
		var err error
		switch word {
		case "$schema", "title", "$defs":
		case "$ref":
			name := strings.TrimPrefix(arg.(string), "#/$defs/")
			err = validate(root, root["$defs"].(map[string]any)[name].(map[string]any), v)
		case "type":
			err = checkType(arg.(string), v)
		case "const":
			if !reflect.DeepEqual(arg, v) {
				err = fmt.Errorf("%v isn't %v", v, arg)
			}
		case "enum":
			err = fmt.Errorf("%v isn't one of %v", v, arg)
			for _, option := range arg.([]any) {
				if reflect.DeepEqual(option, v) {
					err = nil
				}
			}
		case "minimum":
			if n, ok := v.(float64); ok && n < arg.(float64) {
				err = fmt.Errorf("%v is below %v", v, arg)
			}
		case "minLength":
			if s, ok := v.(string); ok && float64(len([]rune(s))) < arg.(float64) {
				err = fmt.Errorf("%q is too short", s)
			}
		case "required":
			for _, name := range arg.([]any) {
				if _, ok := object[name.(string)]; !ok {
					err = fmt.Errorf("%v is missing", name)
				}
			}
		case "properties":
			for name, sub := range arg.(map[string]any) {
				if value, ok := object[name]; ok && err == nil {
					if e := validate(root, sub.(map[string]any), value); e != nil {
						err = fmt.Errorf("%s: %w", name, e)
					}
				}
			}
		case "additionalProperties":
			for name := range object {
				if _, ok := schema["properties"].(map[string]any)[name]; !ok {
					err = fmt.Errorf("unexpected %s", name)
				}
			}
		case "items":
			for _, item := range v.([]any) {
				if e := validate(root, arg.(map[string]any), item); e != nil {
					err = e
				}
			}
		case "oneOf":
			matches := 0
			for _, option := range arg.([]any) {
				if validate(root, option.(map[string]any), v) == nil {
					matches++
				}
			}
			if matches != 1 {
				err = fmt.Errorf("matches %d of the options", matches)
			}
		default:
			err = fmt.Errorf("schema keyword %s isn't supported here", word)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func checkType(want string, v any) error {
	ok := false
	switch want {
	case "object":
		_, ok = v.(map[string]any)
	case "array":
		_, ok = v.([]any)
	case "string":
		_, ok = v.(string)
	case "boolean":
		_, ok = v.(bool)
	case "number":
		_, ok = v.(float64)
	case "integer":
		n, isNumber := v.(float64)
		ok = isNumber && n == float64(int64(n))
	}
	if !ok {
		return fmt.Errorf("%v isn't of type %s", v, want)
	}
	return nil
}
