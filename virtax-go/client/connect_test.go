package client

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"

	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
)

const secret = "vxk_do_not_show_me_0123456789"

func TestParseEndpoint(t *testing.T) {
	for _, test := range []struct {
		in, address string
		tls         bool
	}{
		{"https://api.example.com", "api.example.com:443", true},
		{"https://api.example.com/", "api.example.com:443", true},
		{"HTTPS://api.example.com:8443", "api.example.com:8443", true},
		{"https://[2001:db8::1]", "[2001:db8::1]:443", true},
		{"https://[2001:db8::1]:8443", "[2001:db8::1]:8443", true},
		{"http://10.0.0.10", "10.0.0.10:7400", false},
		{"http://10.0.0.10:80", "10.0.0.10:80", false},
		{"http://localhost/", "localhost:7400", false},
		{"10.0.0.10", "10.0.0.10:7400", false},
		{"10.0.0.10:7401", "10.0.0.10:7401", false},
		{"control-1", "control-1:7400", false},
		{"control-1:7401", "control-1:7401", false},
		{"::1", "[::1]:7400", false},
		{"[::1]", "[::1]:7400", false},
		{"[::1]:7401", "[::1]:7401", false},
		{"http://[fe80::1%eth0]", "[fe80::1%eth0]:7400", false},
	} {
		got, err := parseEndpoint(test.in)
		if err != nil || got.address != test.address || got.tls != test.tls {
			t.Errorf("parseEndpoint(%q) = %+v, %v; want %s, TLS %v", test.in, got, err, test.address, test.tls)
		}
	}
	for _, in := range []string{
		"https://", "http:///", "ftp://host", "unix:///run/x", "https://host/path", "https://host?x=1", "http://user:pw@host",
		"host:", "host:0", "host:65536", "host:http", "host:1:2", ":7400", "[::1", "[::1]x", "[host]", "[10.0.0.1]:80", "[]", "a b", "https://::g",
	} {
		if got, err := parseEndpoint(in); err == nil {
			t.Errorf("parseEndpoint(%q) = %+v, want an error", in, got)
		} else if strings.Contains(err.Error(), "pw") {
			t.Errorf("the error shows the password: %v", err)
		}
	}
}

func TestConnectRefusesABadConfig(t *testing.T) {
	notPEM := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(notPEM, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		cfg  Config
		code string
	}{
		{"no endpoint", Config{Key: secret}, CodeNoAPI},
		{"a bad endpoint", Config{Endpoint: "ftp://host", Key: secret}, CodeBadConfig},
		{"the key inside the endpoint", Config{Endpoint: "https://host/" + secret, Key: secret}, CodeBadConfig},
		{"a key with a line's end", Config{Endpoint: "host", Key: secret + "\n"}, CodeBadConfig},
		{"no CA file", Config{Endpoint: "https://host", Key: secret, CAFile: notPEM + ".none"}, CodeBadConfig},
		{"a CA file without a certificate", Config{Endpoint: "https://host", Key: secret, CAFile: notPEM}, CodeBadConfig},
	} {
		c, err := Connect(test.cfg)
		if c != nil {
			t.Errorf("%s: got a client", test.name)
		}
		f := wantCode(t, err, test.code, Invalid)
		if strings.Contains(f.Error(), secret) {
			t.Errorf("%s: the error shows the key: %v", test.name, f)
		}
	}
}

func TestFromEnv(t *testing.T) {
	t.Setenv("VIRTAX_API", " https://api.example.com\n")
	t.Setenv("VIRTAX_API_KEY", secret+"\n")
	t.Setenv("VIRTAX_CA", "/etc/ca.pem")
	if got := FromEnv(); !reflect.DeepEqual(got, Config{Endpoint: "https://api.example.com", Key: secret, CAFile: "/etc/ca.pem"}) {
		t.Errorf("FromEnv() = %v", got)
	}
}

func TestTheKeyIsNeverShown(t *testing.T) {
	cfg := Config{Endpoint: "http://127.0.0.1", Key: secret, RetryFor: -1}
	creds := bearer{key: func() string { return secret }}
	c, err := Connect(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	shown := map[string]string{}
	for name, value := range map[string]any{"config": cfg, "pointer": &cfg, "inside": struct{ C Config }{cfg}, "bearer": creds, "client": c} {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
			shown[name+" "+verb] = fmt.Sprintf(verb, value)
		}
	}
	var log bytes.Buffer
	slog.New(slog.NewTextHandler(&log, nil)).Info("text", "config", cfg, "client", c)
	slog.New(slog.NewJSONHandler(&log, nil)).Info("json", "config", cfg)
	shown["log"] = log.String()
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	shown["json"] = string(encoded)

	// A call that fails, with the key on it.
	w := serve(t, func(*grpc.Server) {})
	_, err = w.client(t, cfg).Machine.Get(within(t, 5*time.Second), &machinepb.GetRequest{})
	wantCode(t, err, CodeNotInAPI, Unavailable)
	shown["error"] = fmt.Sprintf("%v %+v %#v", err, err, err)
	w = serve(t, func(*grpc.Server) {})
	w.refuse.Store(1000)
	_, err = w.client(t, cfg).Machine.Get(within(t, 5*time.Second), &machinepb.GetRequest{})
	wantCode(t, err, CodeAPIUnreachable, Unavailable)
	shown["unreachable"] = fmt.Sprintf("%v %+v %#v", err, err, err)

	for name, text := range shown {
		if strings.Contains(text, secret) {
			t.Errorf("%s shows the key: %s", name, text)
		}
	}
}

// authorized answers with what the call carried in its authorization header.
func authorized(s *grpc.Server) {
	machinepb.RegisterMachineServer(s, &machines{get: func(ctx context.Context, _ *machinepb.GetRequest) (*clusterpb.Placed, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		return &clusterpb.Placed{Id: strings.Join(md.Get("authorization"), ",")}, nil
	}})
}

func TestTheKeyIsSent(t *testing.T) {
	w := serve(t, authorized)
	for key, want := range map[string]string{secret: "Bearer " + secret, "": ""} {
		placed, err := w.client(t, Config{Key: key}).Machine.Get(within(t, 5*time.Second), &machinepb.GetRequest{})
		if err != nil || placed.GetId() != want {
			t.Errorf("the server saw %q (%v), want %q", placed.GetId(), err, want)
		}
	}
}

func TestTLS(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	w := serve(t, authorized, grpc.Creds(credentials.NewServerTLSFromCert(&tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key})))

	cfg := Config{Endpoint: "https://127.0.0.1", Key: secret, CAFile: ca}
	placed, err := w.client(t, cfg).Machine.Get(within(t, 5*time.Second), &machinepb.GetRequest{})
	if err != nil || placed.GetId() != "Bearer "+secret {
		t.Errorf("with the CA: %q, %v", placed.GetId(), err)
	}

	// Without the CA the certificate is not trusted, and asking again would not change that.
	cfg.CAFile = ""
	before := w.dials.Load()
	_, err = w.client(t, cfg).Machine.Get(within(t, 5*time.Second), &machinepb.GetRequest{})
	wantCode(t, err, CodeCertificateRefused, Unavailable)
	if got := w.dials.Load() - before; got != 1 {
		t.Errorf("%d dials for a certificate that is not trusted, want 1", got)
	}
}

func TestClose(t *testing.T) {
	w := serve(t, authorized)
	c := w.client(t, Config{})
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	_, err := c.Machine.Get(within(t, 5*time.Second), &machinepb.GetRequest{})
	wantCode(t, err, CodeClosed, Unavailable)
	if err := New(nil).Close(); err != nil {
		t.Errorf("a client made with New: %v", err)
	}
}
