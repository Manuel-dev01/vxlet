package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(config, []byte(`{"target":"127.0.0.1:10250"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name           string
		args           []string
		code           int
		stdout, stderr string // what each must hold
	}{
		{"nothing", nil, 2, "", "relay"},
		{"help", []string{"--help"}, 0, "version", ""},
		{"unknown command lists what there is", []string{"serve"}, 2, "", "relay"},
		{"version", []string{"version"}, 0, "vxlet dev", ""},
		{"stray argument", []string{"version", "x"}, 2, "", "takes no arguments"},
		{"relay help", []string{"relay", "--help"}, 0, "", "-worker"},
		{"relay unknown flag", []string{"relay", "--port=1"}, 2, "", "-port"},
		{"relay without its flags", []string{"relay"}, 1, "", "--listen is missing"},
		{"relay without a config", []string{"relay", "--listen=127.0.0.1"}, 1, "", "--config is missing"},
		// 192.0.2.1 is kept for examples and is no address of this computer, so
		// this gets through every flag and stops at the listen.
		{"relay as virtax starts it", []string{"relay", "--listen=192.0.2.1", "--config=" + config, "--worker=/run/w.sock"},
			1, "", "192.0.2.1:10250"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(c.args, &stdout, &stderr); code != c.code {
				t.Errorf("exit code %d, want %d", code, c.code)
			}
			if !strings.Contains(stdout.String(), c.stdout) || !strings.Contains(stderr.String(), c.stderr) {
				t.Errorf("stdout %q\nstderr %q", &stdout, &stderr)
			}
		})
	}
}

func TestListenAddress(t *testing.T) {
	for _, c := range []struct{ at, want string }{
		{"10.64.255.250", "10.64.255.250:10250"},
		{"fd00::1", "[fd00::1]:10250"},
		{"", ""},
		{"0.0.0.0", ""},
		{"10.64.255.250:10250", ""},
		{"localhost", ""},
	} {
		got, err := listenAddress(c.at)
		if got != c.want || (err == nil) != (c.want != "") {
			t.Errorf("listenAddress(%q) = %q, %v; want %q", c.at, got, err, c.want)
		}
	}
}

func TestReadTarget(t *testing.T) {
	for _, c := range []struct{ name, config, want string }{
		{"loopback", `{"target":"127.0.0.1:10250"}`, "127.0.0.1:10250"},
		{"a host name", `{"target":"controller:10250"}`, "controller:10250"},
		{"no config given", `null`, ""},
		{"no target", `{}`, ""},
		{"no port", `{"target":"127.0.0.1"}`, ""},
		{"no host", `{"target":":10250"}`, ""},
		{"port out of range", `{"target":"127.0.0.1:70000"}`, ""},
		{"not JSON", `target = 1`, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config")
			if err := os.WriteFile(path, []byte(c.config), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := readTarget(path)
			if got != c.want || (err == nil) != (c.want != "") {
				t.Errorf("got %q, %v; want %q", got, err, c.want)
			}
		})
	}
	if _, err := readTarget(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Error("a config file that is not there was taken")
	}
}
