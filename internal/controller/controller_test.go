package controller

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	authenticationclient "k8s.io/client-go/kubernetes/typed/authentication/v1"
	authorizationclient "k8s.io/client-go/kubernetes/typed/authorization/v1"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"

	"github.com/Manuel-dev01/vxlet/agent/guest/guesttest"
	"github.com/Manuel-dev01/vxlet/internal/metrics"
	"github.com/Manuel-dev01/vxlet/internal/metrics/metricstest"
	"github.com/Manuel-dev01/vxlet/internal/report"
	virtaxclient "github.com/Manuel-dev01/vxlet/virtax-go/client"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// kube is a Kubernetes API: a fake one, but for the reviews of the kubelet's callers, which go past what it
// can catch. It signs what is approved, as the controller manager does.
type kube struct {
	*fake.Clientset
	reviews kubernetes.Interface
	ca      *x509.Certificate
	key     *ecdsa.PrivateKey
}

func (k kube) AuthenticationV1() authenticationclient.AuthenticationV1Interface {
	return k.reviews.AuthenticationV1()
}
func (k kube) AuthorizationV1() authorizationclient.AuthorizationV1Interface {
	return k.reviews.AuthorizationV1()
}

func newKube(t *testing.T) kube {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	if ca.Raw, err = x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key); err != nil {
		t.Fatal(err)
	}
	if ca, err = x509.ParseCertificate(ca.Raw); err != nil {
		t.Fatal(err)
	}
	reviews := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var answer any = &authenticationv1.TokenReview{}
		if strings.HasSuffix(r.URL.Path, "subjectaccessreviews") {
			answer = &authorizationv1.SubjectAccessReview{Status: authorizationv1.SubjectAccessReviewStatus{Allowed: true}}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(reviews.Close)
	reviewer, err := kubernetes.NewForConfig(&rest.Config{Host: reviews.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	k := kube{fake.NewClientset(), reviewer, ca, key}
	k.PrependReactor("update", "certificatesigningrequests", func(action clienttesting.Action) (bool, runtime.Object, error) {
		request := action.(clienttesting.UpdateAction).GetObject().(*certificatesv1.CertificateSigningRequest)
		block, _ := pem.Decode(request.Spec.Request)
		asked, err := x509.ParseCertificateRequest(block.Bytes)
		if err != nil {
			return true, nil, err
		}
		request.Status.Certificate = k.sign(t, &x509.Certificate{
			Subject: asked.Subject, DNSNames: asked.DNSNames, IPAddresses: asked.IPAddresses,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}, asked.PublicKey)
		return false, nil, nil // and it is kept
	})
	return k
}

func (k kube) sign(t *testing.T, template *x509.Certificate, public any) []byte {
	template.SerialNumber = big.NewInt(time.Now().UnixNano())
	template.NotBefore, template.NotAfter = time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, template, k.ca, public, k.key)
	if err != nil {
		t.Error(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// apiServer is how the API server calls a kubelet.
func (k kube) apiServer(t *testing.T, host string) *rest.Config {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return &rest.Config{Host: "https://" + host, TLSClientConfig: rest.TLSClientConfig{
		CAData: k.caPEM(),
		CertData: k.sign(t, &x509.Certificate{
			Subject: pkix.Name{CommonName: "system:apiserver", Organization: []string{"system:masters"}}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}, &key.PublicKey),
		KeyData: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}),
	}}
}

func (k kube) caPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: k.ca.Raw})
}

// appImage is an image in a registry of the test's own.
func appImage(t *testing.T) string {
	server := httptest.NewServer(registry.New(registry.Logger(slog.NewLogLogger(slog.DiscardHandler, slog.LevelInfo))))
	t.Cleanup(server.Close)
	reference := strings.TrimPrefix(server.URL, "http://") + "/app:v1"
	ref, err := name.ParseReference(reference)
	if err != nil {
		t.Fatal(err)
	}
	image, err := random.Image(100, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(ref, image); err != nil {
		t.Fatal(err)
	}
	return reference
}

func until(t *testing.T, what string, is func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); !is(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("never: %s", what)
		}
	}
}

// A pod goes through virtual-kubelet, the provider, a machine and its agent, and kubectl reaches it as it
// does on a real node, through the kubelet's API.
func TestRun(t *testing.T) {
	k, control := newKube(t), fakecontrol.New(t, guesttest.Agent(t), fakecontrol.PointsReadyAtOnce())
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listen := free.Addr().String()
	other, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	debug := other.Addr().String()
	_, _ = free.Close(), other.Close()
	callers := filepath.Join(t.TempDir(), "client-ca.crt")
	if err := os.WriteFile(callers, k.caPEM(), 0o600); err != nil {
		t.Fatal(err)
	}
	short, err := os.MkdirTemp("", "v") // a socket's path has about a hundred characters at most
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(short) }()
	socket := filepath.Join(short, "csi.sock")
	var log bytes.Buffer
	counts := metrics.New("v1.37.1+vxlet.test")
	virtax, err := virtaxclient.Connect(virtaxclient.Config{Endpoint: control.Endpoint(), Observe: counts.Call}) // as cmd/vxlet does
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = virtax.Close() }()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	ended := make(chan error, 1)
	go func() {
		ended <- Run(ctx, Config{
			Virtax: virtax, Metrics: counts, Kube: k, Cluster: "test", Architecture: modelpb.Architecture_ARCHITECTURE_X86_64,
			Address: netip.MustParseAddr("127.0.0.1"), Listen: listen,
			Domain: "cluster.local", DNS: netip.MustParseAddr("10.43.0.10"), ServiceCIDR: netip.MustParsePrefix("10.43.0.0/16"),
			KubeCA: k.caPEM(), ClientCAFile: callers, CSISocket: socket, Debug: debug, Version: "v1.37.1+vxlet.test", Log: slog.New(slog.NewTextHandler(&log, nil)),
		})
	}()

	until(t, "the node is ready", func() bool {
		select {
		case err := <-ended:
			t.Fatalf("it ended: %v", err)
		default:
		}
		node, err := k.CoreV1().Nodes().Get(ctx, "virtax-amd64", metav1.GetOptions{})
		return err == nil && node.Status.Conditions[0].Status == corev1.ConditionTrue
	})
	pods := k.CoreV1().Pods("default")
	app := appImage(t)
	create := func(name string, uid types.UID, change ...func(*corev1.Pod)) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: uid},
			Spec:       corev1.PodSpec{NodeName: "virtax-amd64", Containers: []corev1.Container{{Name: "main", Image: app}}},
		}
		for _, one := range change {
			one(pod)
		}
		if _, err := pods.Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	create("web", "6f1c2d3e-0000-4000-8000-000000000001", func(pod *corev1.Pod) {
		pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "PASSWORD", Value: "hunter2"}}
	})
	statusOf := func(name string) corev1.PodStatus {
		pod, err := pods.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return pod.Status
	}
	status := func() corev1.PodStatus { return statusOf("web") }
	until(t, "the pod is ready", func() bool {
		now := status()
		return now.Phase == corev1.PodRunning && now.PodIP != "" && now.ContainerStatuses[0].Ready
	})
	if got := status().ContainerStatuses[0].ImageID; !strings.Contains(got, "/app@sha256:") {
		t.Errorf("the image is %q", got)
	}
	until(t, "its events are told", func() bool {
		events, err := k.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		return err == nil && len(events.Items) > 0
	})

	list, err := control.Dial().Machine.List(ctx, &machinepb.ListRequest{})
	if err != nil || len(list.GetMachines()) != 1 {
		t.Fatalf("machines %v, %v", list, err)
	}
	apiServer := k.apiServer(t, listen)
	client, err := rest.HTTPClientFor(apiServer)
	if err != nil {
		t.Fatal(err)
	}
	control.Log(list.Machines[0].Id, insidepb.Line_STREAM_OUTPUT, "hello")
	answer, err := client.Get("https://" + listen + "/containerLogs/default/web/main")
	if err != nil {
		t.Fatal(err)
	}
	if text, err := io.ReadAll(answer.Body); err != nil || string(text) != "hello\n" {
		t.Errorf("the logs are %q, %v", text, err)
	}

	for path, want := range map[string]string{"/stats/summary": `"podRef"`, "/metrics/resource": "node_cpu_usage_seconds_total"} {
		answer, err = client.Get("https://" + listen + path)
		if err != nil {
			t.Fatal(err)
		}
		if text, err := io.ReadAll(answer.Body); err != nil || !strings.Contains(string(text), want) {
			t.Errorf("%s gives %q, %v", path, text, err)
		}
	}

	control.OnExec(func(_ context.Context, c fakecontrol.Command) (fakecontrol.Ran, error) {
		return fakecontrol.Ran{Output: append([]byte(strings.Join(c.Args, " ")+": "), c.Input...), Code: 7}, nil
	})
	asked := httptest.NewRequest(http.MethodPost, "https://"+listen+"/exec/default/web/main", nil).URL
	query := asked.Query()
	for _, one := range [][2]string{{"command", "wc"}, {"command", "-c"}, {"input", "1"}, {"output", "1"}, {"error", "1"}} {
		query.Add(one[0], one[1])
	}
	asked.RawQuery = query.Encode()
	exec, err := remotecommand.NewSPDYExecutor(apiServer, http.MethodPost, asked)
	if err != nil {
		t.Fatal(err)
	}
	var out, errs bytes.Buffer
	err = exec.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: strings.NewReader("typed"), Stdout: &out, Stderr: &errs})
	if code, ok := err.(utilexec.CodeExitError); !ok || code.Code != 7 || out.String() != "wc -c: typed" {
		t.Errorf("exec gives %v, %q and %q", err, out.String(), errs.String())
	}

	stranger := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: x509.NewCertPool(), InsecureSkipVerify: true}}}
	answer, err = stranger.Get("https://" + listen + "/pods")
	if err != nil {
		t.Fatal(err)
	}
	_ = answer.Body.Close()
	if answer.StatusCode != http.StatusUnauthorized {
		t.Errorf("a stranger gets %s", answer.Status)
	}

	// The API server marks a pod that is to go, and vxlet takes it away once its machine is gone: long before its
	// time to stop is over, and not before that, however short it is.
	remove := func(name string, grace int64) {
		t.Helper()
		pod, err := pods.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		now := metav1.Now()
		pod.DeletionTimestamp, pod.DeletionGracePeriodSeconds = &now, &grace
		if _, err := pods.Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		until(t, name+" is gone", func() bool {
			_, err := pods.Get(ctx, name, metav1.GetOptions{})
			return err != nil
		})
		list, err := control.Dial().Machine.List(ctx, &machinepb.ListRequest{})
		if err != nil || len(list.GetMachines()) != 0 {
			t.Errorf("%s is gone, and its machine is not: %v, %v", name, list, err)
		}
	}
	remove("web", 3600)
	create("db", "6f1c2d3e-0000-4000-8000-000000000002")
	until(t, "the second pod is ready", func() bool {
		of := statusOf("db").ContainerStatuses
		return len(of) > 0 && of[0].Ready
	})
	control.Latency("Machine.Stop", 1500*time.Millisecond)
	remove("db", 1)
	control.Latency("Machine.Stop", 0)

	// The replicas of a Deployment that asks for it start from the memory of the first.
	replicas := int32(4)
	rs, err := k.AppsV1().ReplicaSets("default").Create(ctx, &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "api-5d4", UID: "aaaabbbb-0000-4000-8000-000000000001", Labels: map[string]string{"pod-template-hash": "5d4"}},
		Spec:       appsv1.ReplicaSetSpec{Replicas: &replicas},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range replicas {
		create(fmt.Sprint("api-", i), types.UID(fmt.Sprintf("%08d-0000-4000-8000-000000000003", i)), func(pod *corev1.Pod) {
			pod.Labels, pod.Annotations = map[string]string{"pod-template-hash": "5d4"}, map[string]string{"vxlet.dev/scale": "fork"}
			pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(rs, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))}
		})
	}
	addresses := map[string]bool{}
	for i := range replicas {
		until(t, "the replica is ready", func() bool {
			of := statusOf(fmt.Sprint("api-", i)).ContainerStatuses
			return len(of) > 0 && of[0].Ready
		})
		addresses[statusOf(fmt.Sprint("api-", i)).PodIP] = true
	}
	if len(addresses) != int(replicas) {
		t.Errorf("%d replicas have the addresses %v", replicas, addresses)
	}
	if list, err = control.Dial().Machine.List(ctx, &machinepb.ListRequest{}); err != nil {
		t.Fatal(err)
	}
	forks := 0
	for _, machine := range list.GetMachines() {
		if machine.GetLabels()["vxlet.dev/forked-from"] != "" {
			forks++
		}
	}
	timeline, err := http.Get("http://" + debug + "/debug/timeline")
	if err != nil {
		t.Fatal(err)
	}
	starts, err := io.ReadAll(timeline.Body)
	_ = timeline.Body.Close()
	if n := strings.Count(string(starts), `"forked":true`); err != nil || n != int(replicas)-1 {
		t.Errorf("the timeline has %d forks, %v:\n%s", n, err, starts)
	}
	if forks != int(replicas)-1 {
		t.Errorf("%d of %d replicas were forked", forks, replicas)
	}

	var told report.Status
	until(t, "kubectl vxlet can tell of all replicas and their ready-point", func() bool {
		all, err := report.Read(ctx, k)
		if err != nil || len(all.Nodes) != 1 {
			return false
		}
		told = all.Nodes[0]
		// It is written every 5 s, and one written while the last replicas started has them as they were then.
		starts := slices.ContainsFunc(told.Pods, func(pod report.Pod) bool { return pod.Phase != "running" })
		return !starts && len(told.Pods) == int(replicas) && len(told.Points) == 1 && told.Points[0].Forks == int(replicas)-1
	})
	if told.Node != "virtax-amd64" || told.Cluster != "test" || told.Version != "v1.37.1+vxlet.test" {
		t.Errorf("the status is of %q, %q, %q", told.Node, told.Cluster, told.Version)
	}
	if point := told.Points[0]; point.Namespace != "default" || point.ReplicaSet != "api-5d4" || point.State != "pinned" && point.State != "ready" || point.MemoryBytes == 0 {
		t.Errorf("the ready-point is told as %+v", point)
	}
	cold := 0
	for _, pod := range told.Pods {
		if pod.Machine == "" || pod.Worker == "" || pod.Phase != "running" {
			t.Errorf("a pod is told as %+v", pod)
		}
		if pod.ForkedFrom == "" {
			cold++
		}
	}
	if cold != 1 {
		t.Errorf("%d replicas are told to have started cold: %+v", cold, told.Pods)
	}

	answer, err = http.Get("http://" + debug + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	text, err := io.ReadAll(answer.Body)
	_ = answer.Body.Close()
	if err != nil || answer.StatusCode != http.StatusOK || !strings.HasPrefix(answer.Header.Get("Content-Type"), "text/plain") {
		t.Fatalf("/metrics gives %s, %v, %v", answer.Status, answer.Header, err)
	}
	for _, private := range []string{"hunter2", "api-0", "6f1c2d3e", "aaaabbbb", "default", app, list.GetMachines()[0].GetId()} {
		if strings.Contains(string(text), private) {
			t.Errorf("/metrics tells of %q:\n%s", private, text)
		}
	}
	values := metricstest.Parse(t, bytes.NewReader(text))
	for name, want := range map[string]float64{
		`vxlet_build_info{version="v1.37.1+vxlet.test"}`: 1,
		`vxlet_pod_create_seconds_count{mode="cold"}`:    3, // web, db and the first replica
		`vxlet_pod_create_seconds_count{mode="fork"}`:    float64(replicas) - 1,
		`vxlet_forkscale_forks_total{outcome="ok"}`:      float64(replicas) - 1,
		`vxlet_forkscale_forks_total{outcome="failed"}`:  0,
		"vxlet_forkscale_capture_seconds_count":          1,
		`vxlet_pods{phase="Running"}`:                    float64(replicas),
		`vxlet_pods{phase="Pending"}`:                    0,
		`vxlet_gc_removed_total{kind="pod"}`:             0, // two pods were deleted in the usual way
	} {
		if values[name] != want {
			t.Errorf("%s is %v, want %v", name, values[name], want)
		}
	}
	if n := values[`vxlet_forkscale_points{state="ready"}`] + values[`vxlet_forkscale_points{state="pinned"}`]; n != 1 {
		t.Errorf("%v ready-points", n)
	}
	for _, name := range []string{
		`vxlet_virtax_call_seconds_count{outcome="ok",rpc="Machine.Create"}`, `vxlet_virtax_call_seconds_count{outcome="ok",rpc="Inside.Call"}`,
		"vxlet_service_table_version", "vxlet_service_table_push_seconds_count",
	} {
		if values[name] == 0 {
			t.Errorf("%s is 0", name)
		}
	}
	// Machines and others reach the kubelet API, and these are for the host alone.
	if answer, err = client.Get("https://" + listen + "/metrics"); err != nil {
		t.Fatal(err)
	}
	_ = answer.Body.Close()
	if answer.StatusCode != http.StatusNotFound {
		t.Errorf("the kubelet API has /metrics: %s", answer.Status)
	}

	sidecar, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		t.Errorf("the CSI driver: %v", err)
	} else {
		_ = sidecar.Close()
	}

	stop()
	select {
	case err := <-ended:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("it does not stop")
	}
	if strings.Contains(log.String(), "level=ERROR") {
		t.Errorf("the log has errors:\n%s", log.String())
	}
}
