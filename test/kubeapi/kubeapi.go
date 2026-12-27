// Package kubeapi runs a real Kubernetes API for tests: etcd and kube-apiserver, as the project
// controller-tools packs them for its envtest. Get them for your system from
//
//	https://github.com/kubernetes-sigs/controller-tools/releases (envtest-v1.37.0-<system>-<processor>.tar.gz)
//
// and name the directory with the two programs in KUBEBUILDER_ASSETS.
//
// There is no controller manager and no scheduler. This package signs the certificates of kubelets, as the
// controller manager does, and Namespace makes what every namespace gets from it. The rest is for the test.
package kubeapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/Manuel-dev01/vxlet/test/proc"
)

// Variable names the directory with etcd and kube-apiserver.
const Variable = "KUBEBUILDER_ASSETS"

// The addresses of the Services, and the first of them, which is the API server's own.
const (
	ServiceCIDR = "10.43.0.0/16"
	firstOfThem = "10.43.0.1"
)

const (
	startTime = 90 * time.Second // the first start of a program on Windows can be slow
	stopTime  = 10 * time.Second
	logTail   = 4 << 10
)

// API is a Kubernetes API that runs.
type API struct {
	// Config is of a user who may do everything, and Kubeconfig a file with the same.
	Config     *rest.Config
	Kubeconfig string
	Client     *kubernetes.Clientset
	// Kubectl is the kubectl that came with the API server, and empty when there is none.
	Kubectl string

	dir       string
	authority *authority
	programs  []*program // in the order they were started
	stop      context.CancelFunc
	signing   chan struct{} // closed when the signer has ended
}

type program struct {
	name  string
	cmd   *exec.Cmd
	log   *os.File
	ended chan struct{}
}

// Start starts the API with the programs in assets, and keeps all it writes in dir. Call Stop, also when the
// test failed. The programs end with this process in any case.
func Start(ctx context.Context, assets, dir string) (*API, error) {
	a := &API{dir: dir, signing: make(chan struct{})}
	close(a.signing) // until there is one
	if err := a.start(ctx, assets); err != nil {
		return nil, errors.Join(err, a.Stop())
	}
	return a, nil
}

func (a *API) start(ctx context.Context, assets string) error {
	ctx, cancel := context.WithTimeout(ctx, startTime)
	defer cancel()
	var err error
	if a.authority, err = newAuthority(); err != nil {
		return err
	}
	ports, err := FreePorts(3)
	if err != nil {
		return err
	}
	etcd, peer, secure := "http://"+ports[0], "http://"+ports[1], ports[2]
	files, err := a.files()
	if err != nil {
		return err
	}

	if err := a.run(assets, "etcd",
		"--data-dir="+filepath.Join(a.dir, "etcd"),
		"--listen-client-urls="+etcd, "--advertise-client-urls="+etcd,
		"--listen-peer-urls="+peer, "--initial-advertise-peer-urls="+peer, "--initial-cluster=default="+peer,
		"--unsafe-no-fsync", // what is in it does not outlive the test
	); err != nil {
		return err
	}
	if err := a.until(ctx, "etcd", func(ctx context.Context) error { return healthy(ctx, http.DefaultClient, etcd+"/health") }); err != nil {
		return err
	}

	_, port, err := net.SplitHostPort(secure)
	if err != nil {
		return err
	}
	if err := a.run(assets, "kube-apiserver",
		"--etcd-servers="+etcd,
		"--bind-address=127.0.0.1", "--secure-port="+port,
		"--advertise-address=192.0.2.1", // of nobody: it only has to be in the endpoints of the Service kubernetes
		"--tls-cert-file="+files["server.crt"], "--tls-private-key-file="+files["server.key"],
		"--client-ca-file="+files["ca.crt"],
		"--authorization-mode=Node,RBAC",
		"--allow-privileged=true",
		"--service-cluster-ip-range="+ServiceCIDR,
		"--service-account-issuer=https://kubernetes.default.svc.cluster.local",
		"--service-account-key-file="+files["accounts.key"], "--service-account-signing-key-file="+files["accounts.key"],
		// How it calls a kubelet, and what it checks the kubelet's certificate against, as k3s does.
		"--kubelet-client-certificate="+files["kubelet-client.crt"], "--kubelet-client-key="+files["kubelet-client.key"],
		"--kubelet-certificate-authority="+files["ca.crt"], "--kubelet-preferred-address-types=InternalIP",
		"--audit-policy-file="+files["audit.yaml"], "--audit-log-path="+filepath.Join(a.dir, auditLog), "--audit-log-mode=blocking",
	); err != nil {
		return err
	}

	a.Config = &rest.Config{Host: "https://" + secure, QPS: -1, TLSClientConfig: rest.TLSClientConfig{
		CAData: a.authority.pem, CertData: a.authority.admin.certificate, KeyData: a.authority.admin.key,
	}}
	if a.Client, err = kubernetes.NewForConfig(a.Config); err != nil {
		return err
	}
	if a.Kubeconfig, err = a.kubeconfig("kubeconfig", a.Config.Host, &clientcmdapi.AuthInfo{ClientCertificateData: a.Config.CertData, ClientKeyData: a.Config.KeyData}); err != nil {
		return err
	}
	if kubectl := filepath.Join(assets, "kubectl"+suffix()); exists(kubectl) {
		a.Kubectl = kubectl
	}
	client, err := rest.HTTPClientFor(a.Config)
	if err != nil {
		return err
	}
	if err := a.until(ctx, "kube-apiserver", func(ctx context.Context) error {
		if err := healthy(ctx, client, a.Config.Host+"/readyz"); err != nil {
			return err
		}
		_, err := a.Client.CoreV1().Namespaces().Get(ctx, metav1.NamespaceDefault, metav1.GetOptions{})
		return err
	}); err != nil {
		return err
	}

	signing, stop := context.WithCancel(context.Background())
	a.stop, a.signing = stop, make(chan struct{})
	go func() {
		defer close(a.signing)
		a.sign(signing)
	}()
	return a.furnish(ctx, metav1.NamespaceDefault)
}

func suffix() string {
	if runtime.GOOS == "windows" {
		return ".exe"
	}
	return ""
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func (a *API) run(assets, name string, args ...string) error {
	log, err := os.Create(filepath.Join(a.dir, name+".log"))
	if err != nil {
		return err
	}
	one := &program{name: name, cmd: exec.Command(filepath.Join(assets, name+suffix()), args...), log: log, ended: make(chan struct{})}
	one.cmd.Dir, one.cmd.Stdout, one.cmd.Stderr = a.dir, log, log
	if err := proc.Start(one.cmd); err != nil {
		return errors.Join(fmt.Errorf("start %s: %w", name, err), log.Close())
	}
	a.programs = append(a.programs, one)
	go func() {
		defer close(one.ended)
		_ = one.cmd.Wait()
	}()
	return nil
}

// until waits for the program that was started last.
func (a *API) until(ctx context.Context, name string, ready func(context.Context) error) error {
	one := a.programs[len(a.programs)-1]
	for {
		err := ready(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-one.ended:
			return fmt.Errorf("%s ended: %v. The end of its log:\n%s", name, one.cmd.ProcessState, a.tail(one))
		case <-ctx.Done():
			return fmt.Errorf("%s is not ready: %w. The end of its log:\n%s", name, err, a.tail(one))
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (a *API) tail(one *program) []byte {
	text, _ := os.ReadFile(one.log.Name())
	return text[max(0, len(text)-logTail):]
}

func healthy(ctx context.Context, client *http.Client, url string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	answer, err := client.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = answer.Body.Close() }()
	if answer.StatusCode != http.StatusOK {
		return fmt.Errorf("%s says %s", url, answer.Status)
	}
	return nil
}

// Stop ends the programs.
func (a *API) Stop() error {
	if a.stop != nil {
		a.stop()
	}
	<-a.signing
	var failed []error
	for i := len(a.programs) - 1; i >= 0; i-- {
		one := a.programs[i]
		_ = one.cmd.Process.Kill()
		select {
		case <-one.ended:
		case <-time.After(stopTime):
			failed = append(failed, fmt.Errorf("%s, process %d, does not end", one.name, one.cmd.Process.Pid))
		}
		failed = append(failed, one.log.Close())
	}
	a.programs = nil
	return errors.Join(failed...)
}

// Namespace makes a namespace with what the controller manager puts in each.
func (a *API) Namespace(ctx context.Context, name string) error {
	_, err := a.Client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	return a.furnish(ctx, name)
}

func (a *API) furnish(ctx context.Context, namespace string) error {
	core := a.Client.CoreV1()
	_, account := core.ServiceAccounts(namespace).Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default"}}, metav1.CreateOptions{})
	_, root := core.ConfigMaps(namespace).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "kube-root-ca.crt"}, Data: map[string]string{"ca.crt": string(a.authority.pem)},
	}, metav1.CreateOptions{})
	return errors.Join(account, root)
}

// kubeconfig writes a file of its own in the API's directory.
func (a *API) kubeconfig(file, server string, user *clientcmdapi.AuthInfo) (string, error) {
	config := clientcmdapi.NewConfig()
	config.Clusters["test"] = &clientcmdapi.Cluster{Server: server, CertificateAuthorityData: a.Config.CAData}
	config.AuthInfos["user"] = user
	config.Contexts["test"] = &clientcmdapi.Context{Cluster: "test", AuthInfo: "user"}
	config.CurrentContext = "test"
	path := filepath.Join(a.dir, file)
	return path, clientcmd.WriteToFile(*config, path)
}

// Account writes a kubeconfig for a service account, which has to be there, and gives its path. server is where the
// API is reached: at its own address when empty.
func (a *API) Account(ctx context.Context, namespace, name, server string) (string, error) {
	hours := int64(lifetime / time.Second)
	answer, err := a.Client.CoreV1().ServiceAccounts(namespace).CreateToken(ctx, name,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: &hours}}, metav1.CreateOptions{})
	if err != nil {
		return "", err
	}
	if server == "" {
		server = a.Config.Host
	}
	return a.kubeconfig(fmt.Sprintf("kubeconfig-%s-%d", name, rand.Uint32()), server, &clientcmdapi.AuthInfo{Token: answer.Status.Token})
}

// Call is what somebody asked of the API, and the answer to it.
type Call struct {
	User struct {
		Username string `json:"username"`
	} `json:"user"`
	Verb   string `json:"verb"`
	Object struct {
		Group       string `json:"apiGroup"`
		Resource    string `json:"resource"`
		Subresource string `json:"subresource"`
		Namespace   string `json:"namespace"`
		Name        string `json:"name"`
	} `json:"objectRef"`
	Status struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"responseStatus"`
	At time.Time `json:"requestReceivedTimestamp"`
}

// auditLog has a line for each answer that a service account got, and for no others.
const (
	auditLog    = "audit.log"
	auditPolicy = `apiVersion: audit.k8s.io/v1
kind: Policy
omitStages: [RequestReceived]
rules:
  - level: Metadata
    userGroups: ["system:serviceaccounts"]
  - level: None
`
)

// Calls are those that a service account has made so far. A watch is in it once it has begun, and again when it ends.
func (a *API) Calls(namespace, name string) ([]Call, error) {
	text, err := os.ReadFile(filepath.Join(a.dir, auditLog))
	if err != nil {
		return nil, err
	}
	var calls []Call
	for line := range bytes.Lines(text) {
		var one Call
		if !bytes.HasSuffix(line, []byte("\n")) {
			break // it is being written
		}
		if err := json.Unmarshal(line, &one); err != nil {
			return nil, err
		}
		if one.User.Username == "system:serviceaccount:"+namespace+":"+name {
			calls = append(calls, one)
		}
	}
	return calls, nil
}

// files writes what the API server reads, and gives the paths.
func (a *API) files() (map[string]string, error) {
	paths := map[string]string{}
	for name, text := range map[string][]byte{
		"ca.crt":     a.authority.pem,
		"server.crt": a.authority.server.certificate, "server.key": a.authority.server.key,
		"kubelet-client.crt": a.authority.kubelets.certificate, "kubelet-client.key": a.authority.kubelets.key,
		"accounts.key": a.authority.accounts, "audit.yaml": []byte(auditPolicy),
	} {
		paths[name] = filepath.Join(a.dir, name)
		if err := os.WriteFile(paths[name], text, 0o600); err != nil {
			return nil, err
		}
	}
	return paths, nil
}

// FreePorts gives addresses on which nobody listens now. The ports are below those that systems give to
// connections: one of these could be taken before somebody listens there, or while nobody does.
func FreePorts(n int) ([]string, error) {
	var found []string
	var err error
	for tries := 0; len(found) < n && tries < 100; tries++ {
		var listener net.Listener
		listener, err = net.Listen("tcp", fmt.Sprint("127.0.0.1:", 20000+rand.IntN(12000)))
		if err != nil {
			continue // another one is
		}
		defer func() { _ = listener.Close() }() // all of them at the end, so that they differ
		found = append(found, listener.Addr().String())
	}
	if len(found) < n {
		return nil, fmt.Errorf("find %d free ports: %w", n, err)
	}
	return found, nil
}
