package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSaveLoadKeepsSecretsOutOfPlaintext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	s, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	c, err := s.SaveCluster(Cluster{Name: "prod", BootstrapServers: []string{"b:9092"}, Security: SecSASLSSL,
		SASL: SASL{Mechanism: MechScramSHA512, Username: "u", Password: "s3cret!"}})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)
	if strings.Contains(string(raw), "s3cret!") {
		t.Fatal("password stored in plain text")
	}
	s2, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := s2.Cluster(c.ID)
	if !ok || got.SASL.Password != "s3cret!" || len(s2.Warnings) > 0 {
		t.Fatalf("reload: %+v %v", got, s2.Warnings)
	}
	if _, err := s2.SaveCluster(Cluster{Name: "x", BootstrapServers: []string{"b"}, Security: SecSASLSSL, SASL: SASL{Mechanism: "GSSAPI", Username: "u"}}); err == nil {
		t.Fatal("expected unsupported mechanism error")
	}
	if err := s2.DeleteCluster(c.ID); err != nil {
		t.Fatal(err)
	}
	if s3, _ := Load(path); len(s3.Clusters()) != 0 {
		t.Fatal("delete not persisted")
	}
}

func TestClientIDGeneratedOnceAndUnique(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	s1, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	id := s1.ClientID()
	if !validClientID(id) {
		t.Fatalf("bad id %q", id)
	}
	s2, _ := Load(path)
	if s2.ClientID() != id {
		t.Fatalf("id not kept across runs: %q vs %q", id, s2.ClientID())
	}
	// Another installation (another config) gets a different id.
	s3, _ := Load(filepath.Join(t.TempDir(), "config.yaml"))
	if s3.ClientID() == id {
		t.Fatal("two installations share a client id")
	}
	// A hand-edited id that could clash with another app is replaced.
	if err := os.WriteFile(path, []byte("clientId: my-service\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s4, _ := Load(path)
	if s4.ClientID() == "my-service" || !validClientID(s4.ClientID()) {
		t.Fatalf("edited id kept: %q", s4.ClientID())
	}
}
