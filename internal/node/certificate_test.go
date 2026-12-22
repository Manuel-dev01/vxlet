package node

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

// authority is a certificate authority of a cluster.
type authority struct {
	t    *testing.T
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	life time.Duration
}

func newAuthority(t *testing.T) *authority {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().AddDate(10, 0, 0),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &authority{t: t, cert: cert, key: key, life: 365 * 24 * time.Hour}
}

func (a *authority) pem() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw})
}

func (a *authority) sign(template *x509.Certificate, public any) []byte {
	template.SerialNumber = big.NewInt(time.Now().UnixNano())
	template.NotBefore = time.Now().Add(-5 * time.Minute)
	template.NotAfter = template.NotBefore.Add(a.life)
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, public, a.key)
	if err != nil {
		a.t.Error(err)
	}
	return der
}

// check is ValidateKubeletServingCSR of kubernetes v1.37.1, pkg/apis/certificates/helpers.go.
func check(csr *x509.CertificateRequest, usages []certificatesv1.KeyUsage) error {
	usages = slices.Sorted(slices.Values(usages))
	switch {
	case !reflect.DeepEqual(csr.Subject.Organization, []string{"system:nodes"}):
		return errors.New("subject organization is not system:nodes")
	case len(csr.DNSNames) == 0 && len(csr.IPAddresses) == 0:
		return errors.New("DNS or IP subjectAltName is required")
	case len(csr.EmailAddresses) > 0:
		return errors.New("Email subjectAltNames are not allowed") //nolint:staticcheck // as it is there
	case len(csr.URIs) > 0:
		return errors.New("URI subjectAltNames are not allowed")
	case !slices.Equal(usages, []certificatesv1.KeyUsage{"digital signature", "key encipherment", "server auth"}) &&
		!slices.Equal(usages, []certificatesv1.KeyUsage{"digital signature", "server auth"}):
		return errors.New("usages did not match")
	case !strings.HasPrefix(csr.Subject.CommonName, "system:node:"):
		return errors.New("subject common name does not begin with system:node:")
	}
	return nil
}

// signer is a cluster whose controller manager signs what was approved, a while later.
type signer struct {
	*fake.Clientset
	ca *authority
}

func newSigner(ctx context.Context, ca *authority) *signer {
	s := &signer{fake.NewClientset(), ca}
	s.PrependReactor("update", "certificatesigningrequests", func(action clienttesting.Action) (bool, kruntime.Object, error) {
		if action.GetSubresource() == "approval" {
			time.AfterFunc(1500*time.Millisecond, func() { s.work(ctx) })
		}
		return false, nil, nil
	})
	return s
}

func (s *signer) work(ctx context.Context) {
	requests := s.CertificatesV1().CertificateSigningRequests()
	all, err := requests.List(ctx, metav1.ListOptions{})
	if err != nil {
		return
	}
	for _, r := range all.Items {
		is := func(kind certificatesv1.RequestConditionType) bool {
			return slices.ContainsFunc(r.Status.Conditions, func(c certificatesv1.CertificateSigningRequestCondition) bool {
				return c.Type == kind && c.Status == corev1.ConditionTrue
			})
		}
		if r.Spec.SignerName != "kubernetes.io/kubelet-serving" || !is("Approved") || is("Failed") || len(r.Status.Certificate) > 0 {
			continue
		}
		block, _ := pem.Decode(r.Spec.Request)
		csr, err := x509.ParseCertificateRequest(block.Bytes)
		if err != nil {
			s.ca.t.Error(err)
			return
		}
		if err := check(csr, r.Spec.Usages); err != nil {
			r.Status.Conditions = append(r.Status.Conditions, certificatesv1.CertificateSigningRequestCondition{
				Type: "Failed", Status: "True", Reason: "SignerValidationFailure", Message: err.Error(),
			})
		} else {
			r.Status.Certificate = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.ca.sign(&x509.Certificate{
				Subject: csr.Subject, DNSNames: csr.DNSNames, IPAddresses: csr.IPAddresses,
				KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}, csr.PublicKey)})
		}
		if _, err := requests.UpdateStatus(ctx, &r, metav1.UpdateOptions{}); err != nil {
			s.ca.t.Error(err)
		}
	}
}

func (s *signer) requests() int {
	n := 0
	for _, action := range s.Actions() {
		if action.Matches("create", "certificatesigningrequests") {
			n++
		}
	}
	return n
}

// served is the certificate that the API server gets to see. It checks it as the API server does.
func served(t *testing.T, cert *Certificate, ca *authority) *x509.Certificate {
	t.Helper()
	near, far := net.Pipe()
	defer near.Close()
	defer far.Close()
	go tls.Server(far, TLSConfig(cert)).Handshake() //nolint:errcheck // the client sees it
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	client := tls.Client(near, &tls.Config{RootCAs: roots, ServerName: relay.String()})
	if err := client.Handshake(); err != nil {
		t.Fatalf("the API server refuses the certificate: %v", err)
	}
	return client.ConnectionState().PeerCertificates[0]
}

func TestCertificateIssueAndRenew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		ca := newAuthority(t)
		kube := newSigner(ctx, ca)
		cert := NewCertificate(CertificateConfig{Client: kube, NodeName: "virtax-amd64", Address: relay})
		if _, err := cert.GetCertificate(nil); err == nil {
			t.Error("there is a certificate before one was asked for")
		}
		if err := cert.Ensure(ctx); err != nil {
			t.Fatal(err)
		}
		first := served(t, cert, ca)
		if first.Subject.CommonName != "system:node:virtax-amd64" || !slices.Equal(first.DNSNames, []string{"virtax-amd64"}) {
			t.Errorf("the certificate is for %s, %v", first.Subject, first.DNSNames)
		}

		go cert.Run(ctx)
		time.Sleep(time.Until(first.NotBefore.Add(ca.life * 79 / 100)))
		if n := kube.requests(); n != 1 {
			t.Fatalf("%d requests at 79 %% of the life", n)
		}
		// The signer is away for a day when the renewal is due.
		away := true
		kube.PrependReactor("create", "certificatesigningrequests", func(clienttesting.Action) (bool, kruntime.Object, error) {
			return away, nil, errors.New("the API server is down")
		})
		time.Sleep(time.Until(first.NotBefore.Add(ca.life*80/100 + 24*time.Hour)))
		if now := served(t, cert, ca); !now.Equal(first) {
			t.Error("the old certificate is not served while there is no new one")
		}
		if n := kube.requests(); n < 24 || n > 200 {
			t.Errorf("%d tries in a day", n)
		}
		away = false
		time.Sleep(mostRetry + time.Minute)
		if now := served(t, cert, ca); now.Equal(first) {
			t.Error("the certificate was not renewed")
		}
	})
}

func TestCertificateRefused(t *testing.T) {
	for _, test := range []struct {
		name string
		do   func(*certificatesv1.CertificateSigningRequest) // to a request that is approved
		want string
		wait time.Duration
	}{
		{"denied", func(r *certificatesv1.CertificateSigningRequest) {
			r.Status.Conditions = append(r.Status.Conditions, certificatesv1.CertificateSigningRequestCondition{
				Type: "Denied", Status: "True", Reason: "Policy", Message: "not here",
			})
		}, "Denied: Policy: not here", 0},
		{"nobody signs", func(*certificatesv1.CertificateSigningRequest) {}, "--cluster-signing-kubelet-serving-cert-file", issueTimeout},
		{"for another key", func(r *certificatesv1.CertificateSigningRequest) {
			ca := newAuthority(t)
			r.Status.Certificate = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.sign(&x509.Certificate{}, &ca.key.PublicKey)})
		}, "of no use", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				kube := fake.NewClientset()
				kube.PrependReactor("update", "certificatesigningrequests", func(action clienttesting.Action) (bool, kruntime.Object, error) {
					test.do(action.(clienttesting.UpdateAction).GetObject().(*certificatesv1.CertificateSigningRequest))
					return false, nil, nil
				})
				began := time.Now()
				err := NewCertificate(CertificateConfig{Client: kube, NodeName: "virtax-amd64", Address: relay}).Ensure(t.Context())
				if err == nil || !strings.Contains(err.Error(), test.want) {
					t.Errorf("got %v, want %q", err, test.want)
				}
				if took := time.Since(began); took != test.wait {
					t.Errorf("it took %v, want %v", took, test.wait)
				}
			})
		})
	}
}

// The controller manager writes to a new request as well, so the approval can meet a conflict.
func TestCertificateApprovalConflict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		kube := newSigner(ctx, newAuthority(t))
		conflicts := 0
		kube.PrependReactor("update", "certificatesigningrequests", func(action clienttesting.Action) (bool, kruntime.Object, error) {
			if action.GetSubresource() != "approval" || conflicts == 2 {
				return false, nil, nil
			}
			conflicts++
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "certificatesigningrequests"}, "x", errors.New("changed"))
		})
		cert := NewCertificate(CertificateConfig{Client: kube, NodeName: "virtax-amd64", Address: relay})
		if err := cert.Ensure(ctx); err != nil || conflicts != 2 {
			t.Errorf("after %d conflicts: %v", conflicts, err)
		}
	})
}

func TestCertificateKept(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "certificates")
	file := filepath.Join(dir, "virtax-amd64.pem")
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		ca := newAuthority(t)
		kube := newSigner(ctx, ca)
		// start is a new controller, and says whether it had to ask for a certificate.
		start := func(address netip.Addr, ca []byte) bool {
			t.Helper()
			before := kube.requests()
			cert := NewCertificate(CertificateConfig{Client: kube, NodeName: "virtax-amd64", Address: address, Dir: dir, CA: ca})
			if err := cert.Ensure(ctx); err != nil {
				t.Fatal(err)
			}
			if pair, err := cert.GetCertificate(nil); err != nil || pair.Leaf.VerifyHostname(address.String()) != nil {
				t.Errorf("the certificate is not for %s", address)
			}
			return kube.requests() > before
		}
		other := netip.MustParseAddr("10.64.255.251")
		for _, step := range []struct {
			name    string
			prepare func()
			address netip.Addr
			ca      []byte
			asks    bool
		}{
			{name: "first start", address: relay, ca: ca.pem(), asks: true},
			{name: "second start", address: relay, ca: ca.pem()},
			{name: "no CA to check with", address: relay},
			{name: "a new cluster", address: relay, ca: newAuthority(t).pem(), asks: true},
			{name: "a new address", address: other, ca: ca.pem(), asks: true},
			{name: "a broken file", prepare: func() {
				if err := os.WriteFile(file, []byte("half a certif"), 0o600); err != nil {
					t.Fatal(err)
				}
			}, address: other, asks: true},
			{name: "due for renewal", prepare: func() { time.Sleep(ca.life * 81 / 100) }, address: other, asks: true},
		} {
			if step.prepare != nil {
				step.prepare()
			}
			if asks := start(step.address, step.ca); asks != step.asks {
				t.Errorf("%s: asked for a certificate: %v, want %v", step.name, asks, step.asks)
			}
		}
	})
	left, err := os.ReadDir(dir)
	if err != nil || len(left) != 1 {
		t.Errorf("left in the directory: %v, %v", left, err)
	}
	if info, err := os.Stat(file); err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Errorf("the file with the key: %v, %v", info, err)
	}
}
