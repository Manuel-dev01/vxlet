package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

func TestRun(t *testing.T) {
	t.Setenv("VIRTAX_API", "")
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
		{"up help", []string{"up", "--help"}, 0, "", "-cluster"},
		{"up for other processors", []string{"up", "--arch=mips"}, 2, "", "neither amd64 nor arm64"},
		{"up with a name that fits no label", []string{"up", "--cluster=My_Cluster"}, 2, "", "small letters"},
		{"up with a host name", []string{"up", "--kubelet-address=worker"}, 2, "", "--kubelet-address"},
		{"up without a port", []string{"up", "--kubelet-port=0"}, 2, "", "not a port"},
		{"up with a port only", []string{"up", "--listen=10250"}, 2, "", "--listen"},
		{"up with half a range", []string{"up", "--service-cidr=10.43.0.0"}, 2, "", "--service-cidr"},
		{"up with a DNS elsewhere", []string{"up", "--cluster-dns=10.96.0.10"}, 2, "", "is not in --service-cidr"},
		{"up without virtax", []string{"up"}, 1, "", "VIRTAX_API"},
		{"gc without --dry-run", []string{"gc"}, 2, "", "give --dry-run"},
		{"gc for other processors", []string{"gc", "--dry-run", "--arch=mips"}, 2, "", "neither amd64 nor arm64"},
		{"gc with a name that fits no label", []string{"gc", "--dry-run", "--cluster=My_Cluster"}, 2, "", "small letters"},
		{"gc without virtax", []string{"gc", "--dry-run"}, 1, "", "VIRTAX_API"},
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

// What is left out fits deploy/cluster.toml and k3s.
func TestReadUp(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", "state")
	cfg, kubeconfig, elect, err := readUp([]string{"--cluster=demo", "--arch=arm64"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	got := fmt.Sprint(cfg.Cluster, cfg.Architecture, cfg.Address, cfg.Port, cfg.Listen, cfg.Domain, cfg.DNS, cfg.ServiceCIDR, cfg.Dir, cfg.Version, kubeconfig)
	want := fmt.Sprint("demo", modelpb.Architecture_ARCHITECTURE_ARM64, "10.64.255.250", 10250, "127.0.0.1:10250", "cluster.local", "10.43.0.10", "10.43.0.0/16",
		filepath.Join("state", "vxlet", "demo"), "v1.37.1+vxlet.dev", "")
	if strings.ReplaceAll(got, " ", "") != strings.ReplaceAll(want, " ", "") {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if elect {
		t.Error("it stands by without being asked to")
	}
	if _, _, elect, err = readUp([]string{"--leader-elect"}, io.Discard); err != nil || !elect {
		t.Errorf("--leader-elect: %v, %v", elect, err)
	}
}

// The timeline has no key, so it must not be served to others.
func TestReadUpDebugListen(t *testing.T) {
	for at, good := range map[string]bool{"127.0.0.1:9464": true, "[::1]:1": true, "": true, "0.0.0.0:9464": false, ":9464": false, "10.0.0.1:9464": false, "localhost:9464": false} {
		cfg, _, _, err := readUp([]string{"--debug-listen=" + at}, io.Discard)
		if (err == nil) != good || good && cfg.Debug != at {
			t.Errorf("--debug-listen=%s: %q, %v", at, cfg.Debug, err)
		}
	}
}

func TestReadUpUnusedImages(t *testing.T) {
	for given, want := range map[string]time.Duration{"": time.Hour, "--unused-images=0": 0, "--unused-images=20m": 20 * time.Minute, "--unused-images=-1h": -1, "--unused-images=soon": -1} {
		var args []string
		if given != "" {
			args = append(args, given)
		}
		cfg, _, _, err := readUp(args, io.Discard)
		if (err == nil) != (want >= 0) || err == nil && cfg.UnusedImages != want {
			t.Errorf("%q: %v, %v", given, cfg.UnusedImages, err)
		}
	}
}

func TestReadUpWake(t *testing.T) {
	cfg, _, _, err := readUp(nil, io.Discard)
	if err != nil || cfg.WakeListen != "127.0.0.1:10251" || cfg.WakePorts.String() != "20000-20511" {
		t.Errorf("by default %q, %v, %v", cfg.WakeListen, cfg.WakePorts, err)
	}
	for _, c := range []struct {
		args []string
		good bool
	}{
		{[]string{"--wake-listen="}, true}, {[]string{"--wake-ports="}, true}, {[]string{"--wake-listen=[::1]:9"}, true},
		{[]string{"--wake-listen=0.0.0.0:10251"}, false}, {[]string{"--wake-listen=:10251"}, false},
		{[]string{"--wake-ports=10000-11000", "--wake-listen="}, true},
		{[]string{"--wake-ports=20000"}, false}, {[]string{"--wake-ports=10000-11000"}, false},
	} {
		if _, _, _, err := readUp(c.args, io.Discard); (err == nil) != c.good {
			t.Errorf("%v: %v", c.args, err)
		}
	}
}

func TestReadUpPublic(t *testing.T) {
	cfg, _, _, err := readUp(nil, io.Discard)
	if err != nil || cfg.PublicRange != "" || cfg.PublicAddress.IsValid() {
		t.Errorf("without the flags: %q, %v, %v", cfg.PublicRange, cfg.PublicAddress, err)
	}
	cfg, _, _, err = readUp([]string{"--public-range=ports", "--public-address=192.0.2.1"}, io.Discard)
	if err != nil || cfg.PublicRange != "ports" || cfg.PublicAddress.String() != "192.0.2.1" {
		t.Errorf("with them: %q, %v, %v", cfg.PublicRange, cfg.PublicAddress, err)
	}
	if _, _, _, err = readUp([]string{"--public-address=example.com"}, io.Discard); err == nil {
		t.Error("a name is taken for an address")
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

func TestReadConfig(t *testing.T) {
	for _, c := range []struct{ name, config, want string }{
		{"loopback", `{"target":"127.0.0.1:10250"}`, "127.0.0.1:10250"},
		{"a host name", `{"target":"controller:10250"}`, "controller:10250"},
		{"no config given", `null`, ""},
		{"no target", `{}`, ""},
		{"no port", `{"target":"127.0.0.1"}`, ""},
		{"no host", `{"target":":10250"}`, ""},
		{"port out of range", `{"target":"127.0.0.1:70000"}`, ""},
		{"not JSON", `target = 1`, ""},
		{"wakes too", `{"target":"127.0.0.1:10250","wake_ports":"20000-20511","wake_target":"127.0.0.1:10251"}`, "127.0.0.1:10250"},
		{"no target to wake by", `{"target":"127.0.0.1:10250","wake_ports":"20000-20511"}`, ""},
		{"no ports to wake by", `{"target":"127.0.0.1:10250","wake_target":"127.0.0.1:10251"}`, ""},
		{"the kubelet's port among them", `{"target":"127.0.0.1:10250","wake_ports":"10000-20511","wake_target":"127.0.0.1:10251"}`, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config")
			if err := os.WriteFile(path, []byte(c.config), 0o600); err != nil {
				t.Fatal(err)
			}
			got, ports, err := readConfig(path)
			if got.Target != c.want || (err == nil) != (c.want != "") {
				t.Errorf("got %q, %v; want %q", got, err, c.want)
			}
			if wakes := strings.HasPrefix(c.name, "wakes"); wakes == ports.Empty() || wakes != (got.WakeTarget != "") {
				t.Errorf("it wakes by %v and %q", ports, got.WakeTarget)
			}
		})
	}
	if _, _, err := readConfig(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Error("a config file that is not there was taken")
	}
}

func TestReadUpSysctls(t *testing.T) {
	cfg, _, _, err := readUp([]string{"--allowed-unsafe-sysctls=net.core.somaxconn,kernel.msg*"}, io.Discard)
	if err != nil || len(cfg.AllowedSysctls) != 2 {
		t.Errorf("%q, %v", cfg.AllowedSysctls, err)
	}
	if _, _, _, err := readUp([]string{"--allowed-unsafe-sysctls=net.*.x"}, io.Discard); err == nil {
		t.Error("a pattern that is none was taken")
	}
}
