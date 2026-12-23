package kubeapi

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"time"

	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// lifetime is longer than any test, and signLook how often the signer looks for something to sign.
const lifetime, signLook = 24 * time.Hour, 100 * time.Millisecond

// authority signs for the cluster. The one CA is that of the API server, its clients and the kubelets.
type authority struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	pem         []byte

	server, admin, kubelets pair
	accounts                []byte // the key that signs the tokens of service accounts
}

// pair is a certificate and its key, in PEM.
type pair struct{ certificate, key []byte }

func newAuthority() (*authority, error) {
	a := &authority{}
	var err error
	if a.key, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader); err != nil {
		return nil, err
	}
	a.certificate = &x509.Certificate{
		Subject: pkix.Name{CommonName: "vxlet-test-ca"}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	if a.pem, err = a.sign(a.certificate, &a.key.PublicKey); err != nil {
		return nil, err
	}
	block, _ := pem.Decode(a.pem)
	if a.certificate, err = x509.ParseCertificate(block.Bytes); err != nil {
		return nil, err
	}

	server, client := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	masters := []string{"system:masters"}
	var failed [4]error
	a.server, failed[0] = a.pair(&x509.Certificate{
		Subject: pkix.Name{CommonName: "kube-apiserver"}, ExtKeyUsage: server,
		DNSNames:    []string{"localhost", "kubernetes", "kubernetes.default", "kubernetes.default.svc"},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1), net.ParseIP(firstOfThem)},
	})
	a.admin, failed[1] = a.pair(&x509.Certificate{Subject: pkix.Name{CommonName: "test-admin", Organization: masters}, ExtKeyUsage: client})
	// As k3s names it.
	a.kubelets, failed[2] = a.pair(&x509.Certificate{Subject: pkix.Name{CommonName: "system:apiserver", Organization: masters}, ExtKeyUsage: client})
	var accounts *ecdsa.PrivateKey
	if accounts, failed[3] = ecdsa.GenerateKey(elliptic.P256(), rand.Reader); failed[3] == nil {
		a.accounts, failed[3] = keyText(accounts)
	}
	return a, errors.Join(failed[:]...)
}

func (a *authority) sign(template *x509.Certificate, public any) ([]byte, error) {
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 100))
	if err != nil {
		return nil, err
	}
	now := time.Now()
	template.SerialNumber, template.NotBefore, template.NotAfter = serial, now.Add(-time.Minute), now.Add(lifetime)
	if template.KeyUsage == 0 {
		template.KeyUsage = x509.KeyUsageDigitalSignature
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.certificate, public, a.key)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), err
}

func (a *authority) pair(template *x509.Certificate) (pair, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return pair{}, err
	}
	certificate, err := a.sign(template, &key.PublicKey)
	if err != nil {
		return pair{}, err
	}
	text, err := keyText(key)
	return pair{certificate, text}, err
}

func keyText(key *ecdsa.PrivateKey) ([]byte, error) {
	der, err := x509.MarshalECPrivateKey(key) // the API server reads no other form for the tokens' key
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), err
}

// sign signs the certificates of kubelets that somebody approved, as the controller manager does.
func (a *API) sign(ctx context.Context) {
	requests := a.Client.CertificatesV1().CertificateSigningRequests()
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(signLook):
		}
		list, err := requests.List(ctx, metav1.ListOptions{FieldSelector: "spec.signerName=" + certificatesv1.KubeletServingSignerName})
		if err != nil {
			continue
		}
		for i := range list.Items {
			request := &list.Items[i]
			if !approved(request) || len(request.Status.Certificate) > 0 {
				continue
			}
			block, _ := pem.Decode(request.Spec.Request)
			if block == nil {
				continue
			}
			asked, err := x509.ParseCertificateRequest(block.Bytes)
			if err != nil {
				continue
			}
			if request.Status.Certificate, err = a.authority.sign(&x509.Certificate{
				Subject: asked.Subject, DNSNames: asked.DNSNames, IPAddresses: asked.IPAddresses,
				ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}, asked.PublicKey); err == nil {
				_, _ = requests.UpdateStatus(ctx, request, metav1.UpdateOptions{}) // it is looked at again
			}
		}
	}
}

func approved(request *certificatesv1.CertificateSigningRequest) bool {
	yes := false
	for _, one := range request.Status.Conditions {
		if one.Status != corev1.ConditionTrue {
			continue
		}
		if one.Type != certificatesv1.CertificateApproved {
			return false
		}
		yes = true
	}
	return yes
}
