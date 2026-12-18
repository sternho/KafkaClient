package server

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/sternho/kafkaclient/internal/config"
	"github.com/sternho/kafkaclient/internal/kafka"
)

func setup(t *testing.T) (*httptest.Server, *Server) {
	t.Helper()
	store, err := config.Load(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	mgr := kafka.NewManager(store)
	t.Cleanup(mgr.CloseAll)
	s := &Server{Store: store, Manager: mgr, Token: "tok", Static: fstest.MapFS{"index.html": {Data: []byte("<html>app</html>")}}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return ts, s
}

func call(t *testing.T, ts *httptest.Server, method, path, body string, out any) int {
	t.Helper()
	req, _ := http.NewRequest(method, ts.URL+path, strings.NewReader(body))
	req.Header.Set("X-Token", "tok")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if out != nil {
		_ = json.NewDecoder(res.Body).Decode(out)
	}
	return res.StatusCode
}

func TestSecurity(t *testing.T) {
	ts, _ := setup(t)
	res, _ := http.Get(ts.URL + "/api/clusters")
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: %d", res.StatusCode)
	}
	req, _ := http.NewRequest("GET", ts.URL+"/api/clusters", nil)
	req.Host = "attacker.example"
	req.Header.Set("X-Token", "tok")
	res, _ = http.DefaultClient.Do(req)
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("bad host: %d", res.StatusCode)
	}
	res, _ = http.Get(ts.URL + "/c/x/topics") // SPA fallback
	if res.StatusCode != http.StatusOK {
		t.Fatalf("spa: %d", res.StatusCode)
	}
}

func TestAPIFlow(t *testing.T) {
	fake, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "events"))
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Close()
	ts, _ := setup(t)

	body, _ := json.Marshal(map[string]any{"name": "local", "bootstrapServers": fake.ListenAddrs(), "security": "SASL_PLAINTEXT",
		"sasl": map[string]any{"mechanism": "PLAIN", "username": "u"}, "secrets": map[string]any{"sasl.password": "pw"}, "maxReadMBps": 25})
	var created map[string]any
	if code := call(t, ts, "POST", "/api/clusters", string(body), &created); code != 200 {
		t.Fatalf("create: %d %v", code, created)
	}
	id := created["id"].(string)
	if created["secretsSet"].(map[string]any)["sasl.password"] != true || strings.Contains(fmt.Sprint(created), "pw]") || created["secrets"] != nil {
		t.Fatalf("password must be hidden but marked set: %v", created)
	}
	if created["maxReadMBps"] != float64(25) {
		t.Fatalf("maxReadMBps not saved: %v", created["maxReadMBps"])
	}
	// Switch to PLAINTEXT, omitting the password: it must be kept.
	body, _ = json.Marshal(map[string]any{"name": "local", "bootstrapServers": fake.ListenAddrs(), "security": "PLAINTEXT",
		"sasl": map[string]any{"mechanism": "PLAIN", "username": "u"}})
	var updated map[string]any
	call(t, ts, "PUT", "/api/clusters/"+id, string(body), &updated)
	if updated["secretsSet"].(map[string]any)["sasl.password"] != true {
		t.Fatal("password lost on update")
	}

	var pr kafka.ProduceResult
	if code := call(t, ts, "POST", "/api/clusters/"+id+"/topics/events/produce", `{"value":"hello {{i}}","count":5,"interpolate":true,"partition":-1}`, &pr); code != 200 || pr.Count != 5 {
		t.Fatalf("produce: %d %+v", code, pr)
	}

	// A search without a date/time range is rejected before reading.
	var e0 map[string]string
	if code := call(t, ts, "POST", "/api/clusters/"+id+"/topics/events/consume", `{"start":"earliest","filters":{"filters":[{"field":"value","value":"x"}]}}`, &e0); code != http.StatusBadRequest || !strings.Contains(e0["error"], "date/time range") {
		t.Fatalf("search without range: %d %v", code, e0)
	}
	now := time.Now()
	body, _ = json.Marshal(map[string]any{"start": "timestamp", "timestamp": now.Add(-time.Hour).UnixMilli(), "endTimestamp": now.Add(time.Minute).UnixMilli(), "limit": 10,
		"filters": map[string]any{"filters": []map[string]any{{"field": "value", "op": "regex", "value": "hello [0-2]$"}}}})
	req, _ := http.NewRequest("POST", ts.URL+"/api/clusters/"+id+"/topics/events/consume", bytes.NewReader(body))
	req.Header.Set("X-Token", "tok")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	sc := bufio.NewScanner(res.Body)
	types := map[string]int{}
	for sc.Scan() {
		var e kafka.Event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatal(err)
		}
		types[e.Type]++
	}
	if types["message"] != 3 || types["done"] != 1 || types["meta"] != 1 {
		t.Fatalf("stream events: %v", types)
	}

	var e map[string]string
	if code := call(t, ts, "GET", "/api/clusters/"+id+"/topics/missing", "", &e); code != http.StatusNotFound {
		t.Fatalf("missing topic: %d %v", code, e)
	}
	if code := call(t, ts, "GET", "/api/clusters/nope/topics", "", nil); code != http.StatusNotFound {
		t.Fatalf("missing cluster: %d", code)
	}
}
