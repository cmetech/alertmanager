package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestOscarCliWithoutKeyReachesConfigValidation(t *testing.T) {
	output, err := exec.Command("go", "run", ".", "--config.file=/definitely/missing/alertmanager.yml").CombinedOutput()
	if err == nil || !strings.Contains(string(output), "/definitely/missing/alertmanager.yml") {
		t.Fatalf("CLI did not reach config validation without the key flag: %s", output)
	}
}

func TestReadOscarSilenceMutationKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "key")
	if _, err := readOscarSilenceMutationKey(path); err == nil {
		t.Fatal("missing file accepted")
	}
	if err := os.WriteFile(path, []byte("short\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readOscarSilenceMutationKey(path); err == nil {
		t.Fatal("short key accepted")
	}
	key := "0123456789abcdef0123456789abcdef"
	if err := os.WriteFile(path, []byte(key+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readOscarSilenceMutationKey(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != key {
		t.Fatalf("key mismatch: %q", got)
	}
}

// OSC-1761: a key file that is missing, short or shared stops the start.
func TestOscarArrivalsKeyFile(t *testing.T) {
	dir := t.TempDir()
	write := func(name, key string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(key), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	good := write("good", strings.Repeat("a", 32))
	silence := write("silence", strings.Repeat("s", 32)+"\n")
	for name, tc := range map[string]struct{ path, want string }{
		"missing": {filepath.Join(dir, "missing"), "invalid OSCAR arrivals key file"},
		"short":   {write("short", "short"), "invalid OSCAR arrivals key file"},
		"shared":  {write("shared", strings.Repeat("s", 32)), "key is also in " + silence},
		"good":    {good, "/definitely/missing/alertmanager.yml"},
	} {
		output, err := exec.Command("go", "run", ".", "--config.file=/definitely/missing/alertmanager.yml",
			"--oscar.silence-mutation-key-file="+silence, "--oscar.arrivals-key-file="+tc.path).CombinedOutput()
		if err == nil || !strings.Contains(string(output), tc.want) {
			t.Errorf("%s: want %q, got %s", name, tc.want, output)
		}
	}
}
