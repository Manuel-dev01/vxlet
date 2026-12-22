package node

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/node/nodeutil"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	authenticationclient "k8s.io/client-go/kubernetes/typed/authentication/v1"
	authorizationclient "k8s.io/client-go/kubernetes/typed/authorization/v1"
	"k8s.io/client-go/rest"
)

// caller is a client certificate of ca for a user.
func (a *authority) caller(user string, groups ...string) *tls.Certificate {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		a.t.Fatal(err)
	}
	return &tls.Certificate{PrivateKey: key, Certificate: [][]byte{a.sign(&x509.Certificate{
		Subject: pkix.Name{CommonName: user, Organization: groups}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}, &key.PublicKey)}}
}

// asked is a Kubernetes API whose reviews are answered by a real server, as the webhook clients go around
// what a fake clientset can catch. The rest of it is fake.
type asked struct {
	*fake.Clientset
	reviews kubernetes.Interface
}

func (a asked) AuthenticationV1() authenticationclient.AuthenticationV1Interface {
	return a.reviews.AuthenticationV1()
}
func (a asked) AuthorizationV1() authorizationclient.AuthorizationV1Interface {
	return a.reviews.AuthorizationV1()
}

// reviews answers as a cluster with metrics-server and the usual rights.
func reviews(w http.ResponseWriter, r *http.Request) {
	var answer any
	switch r.URL.Path {
	case "/apis/authentication.k8s.io/v1/tokenreviews":
		review := &authenticationv1.TokenReview{}
		if json.NewDecoder(r.Body).Decode(review) == nil && review.Spec.Token == "good" {
			review.Status.Authenticated = true
			review.Status.User.Username = "system:serviceaccount:kube-system:metrics-server"
		}
		answer = review
	case "/apis/authorization.k8s.io/v1/subjectaccessreviews":
		review := &authorizationv1.SubjectAccessReview{}
		if json.NewDecoder(r.Body).Decode(review) == nil && review.Spec.ResourceAttributes != nil {
			what := review.Spec.ResourceAttributes
			switch review.Spec.User {
			case "system:apiserver":
				review.Status.Allowed = what.Resource == "nodes" && what.Name == "virtax-amd64"
			case "system:serviceaccount:kube-system:metrics-server":
				review.Status.Allowed = what.Subresource == "metrics" || what.Subresource == "stats"
			}
		}
		answer = review
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(answer) //nolint:errcheck
}

func TestAuth(t *testing.T) {
	servers, clients := newAuthority(t), newAuthority(t)
	api := httptest.NewServer(http.HandlerFunc(reviews))
	defer api.Close()
	reviewer, err := kubernetes.NewForConfig(&rest.Config{Host: api.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	kube := asked{fake.NewClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "extension-apiserver-authentication"},
		Data:       map[string]string{"client-ca-file": string(clients.pem())},
	}), reviewer}
	file := filepath.Join(t.TempDir(), "client-ca.crt")
	if err := os.WriteFile(file, clients.pem(), 0o600); err != nil {
		t.Fatal(err)
	}

	cert := NewCertificate(CertificateConfig{
		Client: newSigner(t.Context(), servers), NodeName: "virtax-amd64", Address: netip.MustParseAddr("127.0.0.1"),
	})
	if err := cert.Ensure(t.Context()); err != nil {
		t.Fatal(err)
	}

	for name, clientCAFile := range map[string]string{"CA from a file": file, "CA from the cluster": ""} {
		t.Run(name, func(t *testing.T) {
			// The informer and the server need a real clock and a real connection.
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			auth, err := Auth(ctx, kube, "virtax-amd64", clientCAFile)
			if err != nil {
				t.Fatal(err)
			}
			listener, err := tls.Listen("tcp", "127.0.0.1:0", TLSConfig(cert)) // as nodeutil does
			if err != nil {
				t.Fatal(err)
			}
			server := &http.Server{
				Handler:  nodeutil.WithAuth(auth, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "in") })), //nolint:errcheck
				ErrorLog: log.New(io.Discard, "", 0),
			}
			go server.Serve(listener) //nolint:errcheck
			defer server.Close()

			roots := x509.NewCertPool()
			roots.AddCert(servers.cert)
			call := func(path string, certificate *tls.Certificate, token string) int {
				t.Helper()
				config := &tls.Config{RootCAs: roots}
				if certificate != nil {
					// As client-go does: it is shown whatever the server says it wants.
					config.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return certificate, nil }
				}
				client := &http.Client{Transport: &http.Transport{TLSClientConfig: config, DisableKeepAlives: true}}
				request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+listener.Addr().String()+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				if token != "" {
					request.Header.Set("Authorization", "Bearer "+token)
				}
				answer, err := client.Do(request)
				if err != nil {
					t.Fatal(err)
				}
				answer.Body.Close()
				return answer.StatusCode
			}

			apiServer := clients.caller("system:apiserver", "system:masters")
			for deadline := time.Now().Add(10 * time.Second); call("/containerLogs/a/b/c", apiServer, "") != http.StatusOK; {
				if time.Now().After(deadline) {
					t.Fatal("the API server never gets in")
				}
				time.Sleep(10 * time.Millisecond) // the CA is on its way
			}
			for _, test := range []struct {
				name        string
				path        string
				certificate *tls.Certificate
				token       string
				want        int
			}{
				{"nobody", "/containerLogs/a/b/c", nil, "", 401},
				{"nobody, for metrics", "/metrics/resource", nil, "", 401},
				{"the API server's name from another CA", "/containerLogs/a/b/c", servers.caller("system:apiserver", "system:masters"), "", 401},
				{"a user without the right", "/run/a/b/c", clients.caller("eve"), "", 403},
				{"metrics-server", "/metrics/resource", nil, "good", 200},
				{"metrics-server wants a shell", "/run/a/b/c", nil, "good", 403},
				{"a token nobody knows", "/metrics/resource", nil, "bad", 401},
			} {
				if got := call(test.path, test.certificate, test.token); got != test.want {
					t.Errorf("%s: %d, want %d", test.name, got, test.want)
				}
			}
		})
	}
	if _, err := Auth(t.Context(), kube, "virtax-amd64", filepath.Join(t.TempDir(), "none")); err == nil {
		t.Error("a client CA file that is not there is taken")
	}
}
