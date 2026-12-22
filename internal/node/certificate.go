package node

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

const (
	issueTimeout = 2 * time.Minute
	issuePoll    = time.Second
	firstRetry   = 10 * time.Second
	mostRetry    = 10 * time.Minute
	// longestSleep is how long a wait for the renewal goes without a look at the clock on the wall, which
	// can be set.
	longestSleep = time.Hour
)

// CertificateConfig says for whom the serving certificate of a kubelet API is.
type CertificateConfig struct {
	Client   kubernetes.Interface
	NodeName string
	Address  netip.Addr // as in the node's InternalIP: the API server checks the certificate against it
	// Dir keeps the certificate and its key from one start to the next. In memory only when empty, which
	// costs a CertificateSigningRequest at each start.
	Dir string
	// CA is the PEM bundle of the cluster, as a kubeconfig has it. A certificate in Dir that it did not sign,
	// as after the Kubernetes cluster was made anew, is not used. Without CA that is not checked.
	CA  []byte
	Log *slog.Logger
}

// Certificate gets the serving certificate of a node from the cluster's own signer,
// kubernetes.io/kubelet-serving, and renews it.
//
// What that signer asks for is in ValidateKubeletServingCSR (kubernetes v1.37.1,
// pkg/apis/certificates/helpers.go): the organization system:nodes and nothing else, a common name that
// begins with system:node:, a DNS name or an IP address, no e-mail address or URI, and the usages digital
// signature and server auth, with or without key encipherment. Neither it nor the signing controller reads
// who made the request, so vxlet's own account can make it. The admission plugin NodeRestriction does compare
// the common name with the requester, but only for a requester that is itself a node.
//
// Nobody approves these requests by default. vxlet approves its own, for which its account needs, beside
// create and get on certificatesigningrequests, the verb update on certificatesigningrequests/approval and
// the verb approve on signers with the name kubernetes.io/kubelet-serving.
//
// k3s gives its controller manager the server CA for this signer, and has the API server check kubelets
// against the same CA (pkg/daemons/control/server.go). Read there; unverified until S4.
type Certificate struct {
	cfg     CertificateConfig
	log     *slog.Logger
	current atomic.Pointer[tls.Certificate]
}

// NewCertificate has no certificate yet: call Ensure, and then Run.
func NewCertificate(cfg CertificateConfig) *Certificate {
	log := cfg.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Certificate{cfg: cfg, log: log.With("node", cfg.NodeName)}
}

// GetCertificate is for tls.Config. The API server connects to an address, so there is no name to choose by.
func (c *Certificate) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	if current := c.current.Load(); current != nil {
		return current, nil
	}
	return nil, errors.New("the kubelet API has no certificate yet")
}

// Ensure gets the first certificate: the one in Dir if it is still good, and else one from the cluster.
func (c *Certificate) Ensure(ctx context.Context) error {
	if c.current.Load() != nil {
		return nil
	}
	if c.cfg.Dir != "" {
		kept, err := c.load()
		if err == nil {
			c.current.Store(kept)
			return nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			c.log.Info("the kept certificate is not used", "reason", err)
		}
	}
	return c.renew(ctx)
}

// Run renews the certificate at 80 % of its life, until ctx ends. The old one is served until the new one is
// there. It gets the first one as well when Ensure did not.
func (c *Certificate) Run(ctx context.Context) {
	pause := firstRetry
	for {
		sleep := time.Duration(0)
		if current := c.current.Load(); current != nil {
			sleep = time.Until(renewAt(current.Leaf))
		}
		if sleep <= 0 {
			err := c.renew(ctx)
			if err == nil {
				pause = firstRetry
				continue
			}
			if ctx.Err() == nil {
				c.log.Error("no new kubelet certificate", "error", err, "retry_in", pause)
			}
			sleep, pause = pause, min(2*pause, mostRetry)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(min(sleep, longestSleep)):
		}
	}
}

func renewAt(leaf *x509.Certificate) time.Time {
	return leaf.NotBefore.Add(leaf.NotAfter.Sub(leaf.NotBefore) / 10 * 8)
}

func (c *Certificate) renew(ctx context.Context) error {
	pair, text, err := c.issue(ctx)
	if err != nil {
		return err
	}
	c.current.Store(pair)
	c.log.Info("new kubelet certificate", "until", pair.Leaf.NotAfter, "renewal", renewAt(pair.Leaf))
	if c.cfg.Dir != "" {
		if err := c.keep(text); err != nil {
			c.log.Warn("the kubelet certificate could not be kept", "error", err)
		}
	}
	return nil
}

// issue has the cluster sign a new key. The PEM text holds the certificate and the key.
func (c *Certificate) issue(ctx context.Context) (*tls.Certificate, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, issueTimeout)
	defer cancel()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject:     pkix.Name{CommonName: "system:node:" + c.cfg.NodeName, Organization: []string{"system:nodes"}},
		DNSNames:    []string{c.cfg.NodeName},
		IPAddresses: []net.IP{c.cfg.Address.AsSlice()},
	}, key)
	if err != nil {
		return nil, nil, err
	}
	requests := c.cfg.Client.CertificatesV1().CertificateSigningRequests()
	// The cluster removes old requests itself: signed ones after an hour, others after a day.
	request, err := requests.Create(ctx, &certificatesv1.CertificateSigningRequest{
		ObjectMeta: metav1.ObjectMeta{Name: c.cfg.NodeName + "-serving-" + utilrand.String(8)},
		Spec: certificatesv1.CertificateSigningRequestSpec{
			Request:    pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER}),
			SignerName: certificatesv1.KubeletServingSignerName,
			// No key encipherment: that is for RSA keys.
			Usages: []certificatesv1.KeyUsage{certificatesv1.UsageDigitalSignature, certificatesv1.UsageServerAuth},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("ask for a kubelet certificate: %w", err)
	}
	if err := c.approve(ctx, request); err != nil {
		return nil, nil, fmt.Errorf("approve the certificate request %s: %w", request.Name, err)
	}
	chain, err := c.signed(ctx, request.Name)
	if err != nil {
		return nil, nil, fmt.Errorf("certificate request %s: %w", request.Name, err)
	}
	if !bytes.HasSuffix(chain, []byte("\n")) {
		chain = append(chain, '\n')
	}
	text := append(chain, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})...)
	pair, err := c.read(text)
	if err != nil {
		return nil, nil, fmt.Errorf("the certificate of request %s is of no use: %w", request.Name, err)
	}
	return pair, text, nil
}

func (c *Certificate) approve(ctx context.Context, request *certificatesv1.CertificateSigningRequest) error {
	requests := c.cfg.Client.CertificatesV1().CertificateSigningRequests()
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		approved := request.DeepCopy()
		approved.Status.Conditions = append(approved.Status.Conditions, certificatesv1.CertificateSigningRequestCondition{
			Type: certificatesv1.CertificateApproved, Status: corev1.ConditionTrue,
			Reason: "VxletApproved", Message: "vxlet asked for the certificate of its own kubelet API",
		})
		_, err := requests.UpdateApproval(ctx, request.Name, approved, metav1.UpdateOptions{})
		if apierrors.IsConflict(err) {
			if latest, err := requests.Get(ctx, request.Name, metav1.GetOptions{}); err == nil {
				request = latest
			}
		}
		return err
	})
}

// signed waits for the certificate of an approved request.
func (c *Certificate) signed(ctx context.Context, name string) ([]byte, error) {
	var last error
	for {
		request, err := c.cfg.Client.CertificatesV1().CertificateSigningRequests().Get(ctx, name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			return nil, errors.New("it was removed before it was signed")
		case err != nil:
			last = err // the API server may come back
		default:
			last = nil
			for _, condition := range request.Status.Conditions {
				if condition.Type != certificatesv1.CertificateApproved && condition.Status == corev1.ConditionTrue {
					return nil, fmt.Errorf("%s: %s: %s", condition.Type, condition.Reason, condition.Message)
				}
			}
			if len(request.Status.Certificate) > 0 {
				return request.Status.Certificate, nil
			}
		}
		select {
		case <-ctx.Done():
			if last != nil {
				return nil, last
			}
			return nil, fmt.Errorf("it was approved, and nobody signed it; "+
				"does the controller manager have --cluster-signing-kubelet-serving-cert-file? %w", ctx.Err())
		case <-time.After(issuePoll):
		}
	}
}

// read takes a certificate and its key from PEM, and checks that they are for this node and good now.
func (c *Certificate) read(text []byte) (*tls.Certificate, error) {
	pair, err := tls.X509KeyPair(text, text) // it checks that the two belong together
	if err != nil {
		return nil, err
	}
	leaf := pair.Leaf
	for _, name := range []string{c.cfg.Address.String(), c.cfg.NodeName} {
		if err := leaf.VerifyHostname(name); err != nil {
			return nil, err
		}
	}
	if !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth) {
		return nil, errors.New("it is not for a server")
	}
	if now := time.Now(); now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return nil, fmt.Errorf("it is good from %s until %s", leaf.NotBefore, leaf.NotAfter)
	}
	return &pair, nil
}

func (c *Certificate) file() string { return filepath.Join(c.cfg.Dir, c.cfg.NodeName+".pem") }

func (c *Certificate) load() (*tls.Certificate, error) {
	text, err := os.ReadFile(c.file())
	if err != nil {
		return nil, err
	}
	pair, err := c.read(text)
	if err != nil {
		return nil, err
	}
	if !time.Now().Before(renewAt(pair.Leaf)) {
		return nil, errors.New("it is due for renewal")
	}
	if len(c.cfg.CA) == 0 {
		return pair, nil
	}
	roots, rest := x509.NewCertPool(), x509.NewCertPool()
	if !roots.AppendCertsFromPEM(c.cfg.CA) {
		return nil, errors.New("the cluster's CA cannot be read")
	}
	rest.AppendCertsFromPEM(text)
	_, err = pair.Leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: rest})
	return pair, err
}

// keep writes the certificate and the key as one file, so that they always belong together.
func (c *Certificate) keep(text []byte) error {
	if err := os.MkdirAll(c.cfg.Dir, 0o700); err != nil {
		return err
	}
	file, err := os.CreateTemp(c.cfg.Dir, "new-*") // with mode 0600
	if err != nil {
		return err
	}
	defer os.Remove(file.Name()) // nothing is left there after the rename
	_, err = file.Write(text)
	if err := errors.Join(err, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), c.file())
}
