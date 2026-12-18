package schemareg

import (
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// Fake is an in-memory Schema Registry for tests and the demo cluster.
type Fake struct {
	mu       sync.Mutex
	nextID   int
	byID     map[int]Schema
	subjects map[string][]Schema // versions in order; deleted versions removed
	compat   map[string]string
	global   string
	Requests atomic.Int64
}

// NewFake returns an empty registry.
func NewFake() *Fake {
	return &Fake{nextID: 1, byID: map[int]Schema{}, subjects: map[string][]Schema{}, compat: map[string]string{}, global: "BACKWARD"}
}

// Add registers a schema directly and returns its id.
func (f *Fake) Add(subject string, s Schema) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.addLocked(subject, s)
}

func (f *Fake) addLocked(subject string, s Schema) int {
	if s.SchemaType == TypeAvro {
		s.SchemaType = ""
	}
	for _, v := range f.subjects[subject] {
		if v.Schema == s.Schema && v.SchemaType == s.SchemaType {
			return v.ID
		}
	}
	id := 0
	for i, e := range f.byID {
		if e.Schema == s.Schema && e.SchemaType == s.SchemaType {
			id = i
		}
	}
	if id == 0 {
		id = f.nextID
		f.nextID++
		f.byID[id] = Schema{ID: id, SchemaType: s.SchemaType, Schema: s.Schema, References: s.References}
	}
	vs := f.subjects[subject]
	ver := 1
	if len(vs) > 0 {
		ver = vs[len(vs)-1].Version + 1
	}
	f.subjects[subject] = append(vs, Schema{ID: id, Subject: subject, Version: ver, SchemaType: s.SchemaType, Schema: s.Schema, References: s.References})
	return id
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func notFound(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, http.StatusNotFound, map[string]any{"error_code": code, "message": msg})
}

// ServeHTTP implements the subset of the registry API the client uses.
func (f *Fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.Requests.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	get := func(i int) string {
		if i < len(parts) {
			return parts[i]
		}
		return ""
	}
	switch {
	case r.Method == "GET" && r.URL.Path == "/subjects":
		names := []string{}
		for s := range f.subjects {
			names = append(names, s)
		}
		sort.Strings(names)
		writeJSON(w, 200, names)
	case r.Method == "GET" && r.URL.Path == "/schemas":
		out := []Schema{}
		for _, vs := range f.subjects {
			if len(vs) > 0 {
				out = append(out, vs[len(vs)-1])
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Subject < out[j].Subject })
		writeJSON(w, 200, out)
	case r.Method == "GET" && get(0) == "schemas" && get(1) == "ids":
		id, _ := strconv.Atoi(get(2))
		s, ok := f.byID[id]
		if !ok {
			notFound(w, 40403, "Schema not found")
			return
		}
		writeJSON(w, 200, map[string]any{"schema": s.Schema, "schemaType": s.SchemaType, "references": s.References})
	case get(0) == "subjects" && len(parts) >= 3 && get(2) == "versions":
		subject := get(1)
		vs, ok := f.subjects[subject]
		if !ok && r.Method != "POST" {
			notFound(w, 40401, "Subject '"+subject+"' not found.")
			return
		}
		switch {
		case r.Method == "POST" && len(parts) == 3:
			var s Schema
			_ = json.NewDecoder(r.Body).Decode(&s)
			writeJSON(w, 200, map[string]int{"id": f.addLocked(subject, s)})
		case r.Method == "GET" && len(parts) == 3:
			out := []int{}
			for _, v := range vs {
				out = append(out, v.Version)
			}
			writeJSON(w, 200, out)
		case len(parts) == 4:
			var idx = -1
			if get(3) == "latest" {
				idx = len(vs) - 1
			} else {
				n, _ := strconv.Atoi(get(3))
				for i, v := range vs {
					if v.Version == n {
						idx = i
					}
				}
			}
			if idx < 0 {
				notFound(w, 40402, "Version not found.")
				return
			}
			if r.Method == "DELETE" {
				ver := vs[idx].Version
				f.subjects[subject] = append(vs[:idx:idx], vs[idx+1:]...)
				writeJSON(w, 200, ver)
				return
			}
			writeJSON(w, 200, vs[idx])
		}
	case r.Method == "DELETE" && get(0) == "subjects" && len(parts) == 2:
		vs, ok := f.subjects[get(1)]
		if !ok {
			notFound(w, 40401, "Subject not found.")
			return
		}
		delete(f.subjects, get(1))
		out := []int{}
		for _, v := range vs {
			out = append(out, v.Version)
		}
		writeJSON(w, 200, out)
	case get(0) == "config":
		if r.Method == "PUT" {
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			if len(parts) == 2 {
				f.compat[get(1)] = body["compatibility"]
			} else {
				f.global = body["compatibility"]
			}
			writeJSON(w, 200, body)
			return
		}
		if len(parts) == 2 {
			c, ok := f.compat[get(1)]
			if !ok {
				notFound(w, 40408, "Subject does not have subject-level compatibility configured")
				return
			}
			writeJSON(w, 200, map[string]string{"compatibilityLevel": c})
			return
		}
		writeJSON(w, 200, map[string]string{"compatibilityLevel": f.global})
	case r.Method == "POST" && get(0) == "compatibility":
		if _, ok := f.subjects[get(2)]; !ok {
			notFound(w, 40401, "Subject not found.")
			return
		}
		var s Schema
		_ = json.NewDecoder(r.Body).Decode(&s)
		ok := !strings.Contains(s.Schema, "INCOMPATIBLE")
		resp := map[string]any{"is_compatible": ok}
		if !ok {
			resp["messages"] = []string{"fake: schema marked INCOMPATIBLE"}
		}
		writeJSON(w, 200, resp)
	default:
		notFound(w, 404, "not found")
	}
}
