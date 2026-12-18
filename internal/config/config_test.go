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
