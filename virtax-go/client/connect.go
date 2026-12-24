package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	grpcbackoff "google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

const (
	defaultRetryFor = 10 * time.Second // as long as the TypeScript SDK waits for a leader
	maxAnswer       = 64 << 20         // grpc-go's own limit of 4 MiB is small for a long list
)

// Config says how to reach a cluster's API.
type Config struct {
	// Endpoint is https://host[:port] for TLS, on port 443 unless given, or http://host[:port] or a
	// bare host or address for plaintext, on port 7400 unless given.
	Endpoint string
	// Key is the API key. Without one, the calls that need a key fail with "unproven". Over plaintext
	// it crosses the network readable.
	Key string `json:"-"`
	// CAFile is a PEM file with the authority to trust instead of the system's, such as the
	// installer's .virtax-state/ca.pem. Plaintext does not use it.
	CAFile string
	// RetryFor is how long to repeat a call that is safe to repeat: 10 seconds when 0, and not at all
	// when negative.
	RetryFor time.Duration
	// Observe is told of each call once it is over, such as to measure them. It is called from the goroutines of the
	// callers, several at a time, and has to be quick. It may be nil.
	Observe func(Call) `json:"-"`
}

// FromEnv reads VIRTAX_API, VIRTAX_API_KEY and VIRTAX_CA.
func FromEnv() Config {
	return Config{
		Endpoint: strings.TrimSpace(os.Getenv("VIRTAX_API")),
		Key:      strings.TrimSpace(os.Getenv("VIRTAX_API_KEY")),
		CAFile:   os.Getenv("VIRTAX_CA"),
	}
}

// String leaves the key out, so that a Config can be printed and logged.
func (c Config) String() string {
	key := "none"
	if c.Key != "" {
		key = "set"
	}
	return fmt.Sprintf("{Endpoint:%s Key:(%s) CAFile:%s RetryFor:%s}", hide(c.Endpoint, c.Key), key, c.CAFile, c.RetryFor)
}

// GoString is String, for %#v.
func (c Config) GoString() string { return "client.Config" + c.String() }

// hide takes the key out of a text, for someone who mixed up the two variables.
func hide(text, key string) string {
	if key == "" {
		return text
	}
	return strings.ReplaceAll(text, key, "(key)")
}

// Connect makes a client for a cluster. It does not wait for the connection: a cluster that cannot
// be reached shows at the first call. Close the client when done with it.
func Connect(cfg Config) (*Client, error) { return connect(cfg, realTiming()) }

func connect(cfg Config, t timing, extra ...grpc.DialOption) (*Client, error) {
	if cfg.Endpoint == "" {
		return nil, configFailure(CodeNoAPI, "no address of a cluster's API was given: set VIRTAX_API, or Endpoint in the configuration")
	}
	to, err := parseEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, configFailure(CodeBadConfig, hide(err.Error(), cfg.Key))
	}
	for _, r := range cfg.Key {
		if r <= ' ' || r > '~' { // grpc-go would refuse it at every call
			return nil, configFailure(CodeBadConfig, "the API key has a character in it that no key has, such as a space or a line's end")
		}
	}

	transport := insecure.NewCredentials()
	if to.tls {
		config := &tls.Config{MinVersion: tls.VersionTLS12}
		if cfg.CAFile != "" {
			pem, err := os.ReadFile(cfg.CAFile)
			if err != nil {
				return nil, configFailure(CodeBadConfig, "the CA file cannot be read: "+err.Error())
			}
			config.RootCAs = x509.NewCertPool()
			if !config.RootCAs.AppendCertsFromPEM(pem) {
				return nil, configFailure(CodeBadConfig, "the CA file "+cfg.CAFile+" holds no certificate in PEM form")
			}
		}
		transport = credentials.NewTLS(config)
	}

	r := retrier{window: cfg.RetryFor, delay: t.delay}
	if r.window == 0 {
		r.window = defaultRetryFor
	}
	unary, stream := []grpc.UnaryClientInterceptor{r.unary}, []grpc.StreamClientInterceptor{r.stream}
	if o := observer(cfg.Observe); o != nil { // around the other, so it comes first
		unary, stream = slices.Insert(unary, 0, o.unary), slices.Insert(stream, 0, o.stream)
	}
	options := []grpc.DialOption{
		grpc.WithTransportCredentials(transport),
		grpc.WithUserAgent("virtax-go"),
		grpc.WithChainUnaryInterceptor(unary...),
		grpc.WithChainStreamInterceptor(stream...),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxAnswer)),
		// No retry policy from DNS: what is repeated is decided in retry.go alone.
		grpc.WithDisableServiceConfig(),
		// grpc-go waits longer and longer between dials, up to two minutes, and fails every call
		// meanwhile. A control node that restarts is back within the retry window.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           grpcbackoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 2 * time.Second},
			MinConnectTimeout: 5 * time.Second,
		}),
		// Finds a dead connection under a quiet events stream. A server made with grpc-go ends a
		// connection that is pinged more often than every five minutes.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 6 * time.Minute, Timeout: 20 * time.Second}),
	}
	if cfg.Key != "" {
		key := cfg.Key
		options = append(options, grpc.WithPerRPCCredentials(bearer{key: func() string { return key }, tls: to.tls}))
	}
	// The target is a URL, and the zone of an IPv6 address has a % in it.
	target := "dns:///" + strings.ReplaceAll(to.address, "%", "%25")
	conn, err := grpc.NewClient(target, append(options, extra...)...)
	if err != nil {
		return nil, configFailure(CodeBadConfig, hide(err.Error(), cfg.Key))
	}
	c := New(conn)
	c.timing, c.observe = t, cfg.Observe
	c.close = conn.Close
	return c, nil
}

// Close closes the connection that Connect made, and ends its calls. It does nothing for a client
// made with New, whose connection belongs to the caller.
func (c *Client) Close() error {
	if c.close == nil {
		return nil
	}
	return c.close()
}

func configFailure(code, message string) *Failure {
	return &Failure{Class: Invalid, Code: code, Message: message, GRPC: codes.InvalidArgument}
}

// bearer sends the key with every call. The key is behind a function so that no way of printing a
// value that holds a bearer shows it.
type bearer struct {
	key func() string
	tls bool
}

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + b.key()}, nil
}

// RequireTransportSecurity keeps a client that was asked for TLS from ever sending the key without.
func (b bearer) RequireTransportSecurity() bool { return b.tls }

type endpoint struct {
	address string // host:port, with an IPv6 address in brackets
	tls     bool
}

func parseEndpoint(text string) (endpoint, error) {
	to, port, rest := endpoint{}, "7400", text
	if scheme, after, found := strings.Cut(text, "://"); found {
		switch strings.ToLower(scheme) {
		case "https":
			to.tls, port = true, "443"
		case "http":
		default:
			return to, badEndpoint(text, "its scheme is neither https nor http")
		}
		rest = strings.TrimSuffix(after, "/")
	}
	host := rest
	switch {
	case isAddress(rest): // an IPv6 address without brackets is all colons, and has no port
	case strings.HasPrefix(rest, "[") && strings.HasSuffix(rest, "]"):
		host = rest[1 : len(rest)-1]
	case strings.Contains(rest, ":"):
		var err error
		if host, port, err = net.SplitHostPort(rest); err != nil {
			return to, badEndpoint(text, "it is not a host with a port")
		}
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return to, badEndpoint(text, "its port is not a number from 1 to 65535")
		}
	}
	if strings.HasPrefix(rest, "[") && !strings.Contains(host, ":") {
		return to, badEndpoint(text, "only an IPv6 address goes in brackets")
	}
	if strings.Contains(host, ":") && !isAddress(host) {
		return to, badEndpoint(text, "it is not an IPv6 address")
	}
	if host == "" || strings.ContainsAny(host, "/?#@[]\\ \t\r\n") {
		return to, badEndpoint(text, "it has no plain host name or address")
	}
	to.address = net.JoinHostPort(host, port)
	return to, nil
}

func isAddress(host string) bool {
	_, err := netip.ParseAddr(host)
	return err == nil
}

func badEndpoint(text, why string) error {
	if strings.Contains(text, "@") { // may hold a password
		return fmt.Errorf("the API's address cannot be used: %s; give https://host[:port], http://host[:port] or a bare host", why)
	}
	return fmt.Errorf("the API's address %q cannot be used: %s; give https://host[:port], http://host[:port] or a bare host", text, why)
}
