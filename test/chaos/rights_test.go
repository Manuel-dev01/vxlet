package chaos

import (
	"context"
	"crypto/tls"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/yaml"

	"github.com/Manuel-dev01/vxlet/internal/idle"
	"github.com/Manuel-dev01/vxlet/internal/relay"
	"github.com/Manuel-dev01/vxlet/internal/report"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/test/kubeapi"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// The account that deploy/rbac.yaml makes.
const (
	accountSpace = "vxlet-system"
	accountName  = "vxlet"
	rightsFile   = "../../deploy/rbac.yaml"
)

// limited gives a kubeconfig with the rights of deploy/rbac.yaml, whose API is reached at server, or directly.
func (w *world) limited(server string) string {
	w.Helper()
	if shared.api.Kubectl == "" {
		w.Fatal("there is no kubectl beside the API server, to apply deploy/rbac.yaml with")
	}
	if said, err := exec.Command(shared.api.Kubectl, "--kubeconfig="+shared.api.Kubeconfig, "apply", "-f", rightsFile).CombinedOutput(); err != nil {
		w.Fatalf("apply %s: %v\n%s", rightsFile, err, said)
	}
	file, err := shared.api.Account(w.Context(), accountSpace, accountName, server)
	if err != nil {
		w.Fatal(err)
	}
	return file
}

// rights are what the roles in a file allow, as "verb group/resource".
func rights(t *testing.T, file string) map[string]bool {
	t.Helper()
	text, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for one := range strings.SplitSeq(string(text), "\n---\n") {
		var role rbacv1.ClusterRole // a Role has the same rules
		if err := yaml.Unmarshal([]byte(one), &role); err != nil {
			t.Fatal(err)
		}
		if role.Kind != "ClusterRole" && role.Kind != "Role" {
			continue
		}
		for _, rule := range role.Rules {
			for _, group := range rule.APIGroups {
				for _, resource := range rule.Resources {
					for _, verb := range rule.Verbs {
						found[verb+" "+group+"/"+resource+where(role.Namespace)] = true
					}
				}
			}
		}
	}
	return found
}

func where(namespace string) string {
	if namespace == "" {
		return ""
	}
	return " in " + namespace
}

// relayed runs the relay for pods that sleep, and gives its ports. A connection to them goes to target.
func (w *world) relayed(target string) string {
	w.Helper()
	for range 50 {
		ports, err := kubeapi.FreePorts(1)
		if err != nil {
			w.Fatal(err)
		}
		_, first, _ := net.SplitHostPort(ports[0])
		var from int
		_, _ = fmt.Sscan(first, &from)
		var all []net.Listener
		for port := from; port < from+4; port++ {
			if ln, err := net.Listen("tcp", fmt.Sprint("127.0.0.1:", port)); err == nil {
				all = append(all, ln)
			}
		}
		if len(all) < 4 {
			for _, ln := range all {
				_ = ln.Close()
			}
			continue
		}
		ctx, stop := context.WithCancel(context.Background())
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			_ = (&relay.Relay{Target: target, Announce: true, DrainTimeout: time.Millisecond}).Serve(ctx, relay.Join(all...))
		}()
		w.Cleanup(func() { stop(); <-ended })
		return fmt.Sprintf("%d-%d", from, from+3)
	}
	w.Fatal("no four free ports in a row")
	return ""
}

// TestRights runs vxlet with the rights of deploy/rbac.yaml through what it can do. The API server's audit log says
// what it was refused, also when vxlet says nothing of it, and which rights it did not need.
func TestRights(t *testing.T) {
	w := newWorld(t, twoWorkers...)
	kubeconfig := w.limited("")
	// What an earlier test left would be found, and is to be made.
	ctx, now := t.Context(), metav1.DeleteOptions{}
	for _, err := range []error{
		w.kube.CoreV1().ConfigMaps(report.Namespace).Delete(ctx, report.Name, now),
		w.kube.CoordinationV1().Leases(report.Namespace).Delete(ctx, "vxlet-"+nodeName, now),
		w.kube.CoordinationV1().Leases(corev1.NamespaceNodeLease).Delete(ctx, nodeName, now),
	} {
		if err != nil && !apierrors.IsNotFound(err) {
			t.Fatal(err)
		}
	}
	// It asks for the pod of this, which there is none of.
	orphan := state.ForPod(clusterName, state.RolePod, state.Pod{UID: "0b5cf4d4-6b57-4a4c-8f3a-0d1a6d3f0001", Namespace: w.namespace, Name: "gone"})
	left, err := w.virtax.Disk.Create(ctx, &diskpb.CreateRequest{Size: 1 << 20, Described: &modelpb.Described{Name: proto.String("root-0b5cf4d46b57"), Labels: &modelpb.Labels{Labels: orphan}}})
	if err != nil {
		t.Fatal(err)
	}
	wake, err := kubeapi.FreePorts(1)
	if err != nil {
		t.Fatal(err)
	}
	vxlet := w.start("--kubeconfig="+kubeconfig, "--leader-elect", "--wake-listen="+wake[0], "--wake-ports="+w.relayed(wake[0]))
	gone := func(names ...string) {
		t.Helper()
		for _, name := range names {
			w.remove(name)
		}
		for _, name := range names {
			w.until("the pod "+name+" is gone", func() bool { return w.get(name) == nil })
		}
	}

	w.until("what belongs to no pod is removed", func() bool {
		_, err := w.virtax.Disk.Get(ctx, &diskpb.GetRequest{Disk: left.GetId()})
		return err != nil
	})

	t.Log("a pod moves")
	moveWeb(w)
	webHasMoved(w)

	t.Log("kubectl logs, and a caller with a token")
	if _, err := w.kube.CoreV1().Pods(w.namespace).GetLogs("web", &corev1.PodLogOptions{}).DoRaw(ctx); err != nil {
		t.Error(err)
	}
	if code := w.askWithToken("/pods"); code != http.StatusForbidden {
		t.Errorf("the kubelet API answers a service account without rights with %d", code)
	}

	t.Log("a copy of a pod")
	w.pod("copy", func(pod *corev1.Pod) { pod.Annotations = map[string]string{state.AnnotationForkOf: "web"} })
	w.ready("copy")
	webWasForked(w)
	gone("web", "copy")

	t.Log("files of a ConfigMap that changes")
	showsSettings(w)
	otherKeys(w)
	hasOtherFiles(w)
	gone("web")

	t.Log("a volume")
	volumeIsUsed(w)
	gone("web")

	t.Log("scale-out by fork, and a Service from outside")
	if _, err := w.kube.CoreV1().Services(w.namespace).Create(ctx, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "api"},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer, Selector: map[string]string{"app": "api"},
			Ports: []corev1.ServicePort{{Port: 30080}}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	w.playEndpoints("api")
	w.deploy("api", 1)
	w.converges()
	w.scale("api", 3)
	w.converges()
	if forks := w.forks(); forks != 2 {
		t.Errorf("%d of 3 replicas were forked, want 2", forks)
	}
	w.until("the load balancer has an address", func() bool {
		service, err := w.kube.CoreV1().Services(w.namespace).Get(ctx, "api", metav1.GetOptions{})
		return err == nil && len(service.Status.LoadBalancer.Ingress) == 1
	})
	w.scale("api", 0)

	t.Log("a pod sleeps, and wakes")
	w.service("nap")
	w.playEndpoints("nap")
	w.deploy("nap", 1, func(set *appsv1.ReplicaSet) {
		set.Spec.Template.Annotations = map[string]string{idle.AnnotationAfter: "10s"}
	})
	w.converges()
	asleep := func() bool {
		pods := w.podsOf("nap")
		return len(pods) == 1 && idle.Asleep(&pods[0]) && pods[0].Annotations[idle.AnnotationUsed] != ""
	}
	w.until("the pod sleeps", asleep)
	if _, err := w.kube.CoreV1().Pods(w.namespace).GetLogs(w.podsOf("nap")[0].Name, &corev1.PodLogOptions{}).DoRaw(ctx); err != nil {
		t.Error(err)
	}
	w.until("the pod is awake", func() bool { return !asleep() })
	w.scale("nap", 0) // or it would sleep again

	t.Log("an event that repeats")
	w.pod("bad", func(pod *corev1.Pod) { // its probe fails each second, for the same reason
		pod.Spec.Containers[0].ReadinessProbe = &corev1.Probe{PeriodSeconds: 1, TimeoutSeconds: 1, FailureThreshold: 1,
			ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(1)}}}
	})
	w.until("an event was told twice", func() bool {
		events, err := w.kube.CoreV1().Events(w.namespace).List(ctx, metav1.ListOptions{})
		return err == nil && slices.ContainsFunc(events.Items, func(one corev1.Event) bool { return one.Count > 1 })
	})
	gone("bad")
	w.converges()

	calls, err := shared.api.Calls(accountSpace, accountName)
	if err != nil || len(calls) == 0 {
		t.Fatalf("%d calls, %v", len(calls), err)
	}
	allowed, refused := rights(t, rightsFile), map[string]string{}
	for _, call := range calls {
		what := call.Object.Resource
		if call.Object.Subresource != "" {
			what += "/" + call.Object.Subresource
		}
		what = call.Verb + " " + call.Object.Group + "/" + what
		if call.Status.Code == http.StatusForbidden {
			refused[what] = call.Status.Message
		}
		delete(allowed, what)
		delete(allowed, what+where(call.Object.Namespace))
		if rest, watch := strings.CutPrefix(what, "watch "); watch {
			// client-go has a watch begin with what is there, and lists only when the API server cannot do that.
			delete(allowed, "list "+rest)
		}
	}
	for _, what := range slices.Sorted(maps.Keys(refused)) {
		t.Errorf("refused: %s: %s", what, refused[what])
	}
	// The API server asks for this one itself, when vxlet approves its certificate, and does not log it.
	delete(allowed, "approve certificates.k8s.io/signers")
	for _, what := range slices.Sorted(maps.Keys(allowed)) {
		t.Errorf("deploy/rbac.yaml allows what was not used: %s", what)
	}
	t.Logf("%d calls", len(calls))
	if lines := vxlet.errors(); len(lines) != 0 {
		t.Errorf("vxlet logged errors: %q", lines)
	}
}

// askWithToken asks the kubelet API as the namespace's service account, which may do nothing.
func (w *world) askWithToken(path string) int {
	w.Helper()
	file, err := shared.api.Account(w.Context(), w.namespace, "default", "")
	if err != nil {
		w.Fatal(err)
	}
	config, err := clientcmd.BuildConfigFromFlags("", file)
	if err != nil {
		w.Fatal(err)
	}
	request, err := http.NewRequestWithContext(w.Context(), http.MethodGet, "https://"+w.listen+path, nil)
	if err != nil {
		w.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+config.BearerToken)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}} // of this test's own vxlet
	defer client.CloseIdleConnections()
	answer, err := client.Do(request)
	if err != nil {
		w.Fatal(err)
	}
	defer func() { _ = answer.Body.Close() }()
	return answer.StatusCode
}

func (w *world) podsOf(app string) []corev1.Pod {
	w.Helper()
	list, err := w.kube.CoreV1().Pods(w.namespace).List(w.Context(), metav1.ListOptions{LabelSelector: "app=" + app})
	if err != nil {
		w.Fatal(err)
	}
	return list.Items
}

// playEndpoints plays the controller of EndpointSlices for one Service, until the test ends: the slice has the pods with
// the label app, and which of them are ready.
func (w *world) playEndpoints(service string) {
	w.Helper()
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan struct{})
	w.Cleanup(func() { stop(); <-ended })
	slices := w.kube.DiscoveryV1().EndpointSlices(w.namespace)
	port, protocol := int32(80), corev1.ProtocolTCP
	slice, err := slices.Create(ctx, &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Name: service + "-pods", Labels: map[string]string{discoveryv1.LabelServiceName: service}},
		AddressType: discoveryv1.AddressTypeIPv4, Ports: []discoveryv1.EndpointPort{{Port: &port, Protocol: &protocol}},
	}, metav1.CreateOptions{})
	if err != nil {
		w.Fatal(err)
	}
	go func() {
		defer close(ended)
		for ; ctx.Err() == nil; time.Sleep(100 * time.Millisecond) {
			pods, err := w.kube.CoreV1().Pods(w.namespace).List(ctx, metav1.ListOptions{LabelSelector: "app=" + service})
			if err != nil {
				continue
			}
			next := slice.DeepCopy()
			next.Endpoints = nil
			for i := range pods.Items {
				pod := &pods.Items[i]
				if ready := isReady(pod); pod.Status.PodIP != "" && pod.DeletionTimestamp == nil {
					next.Endpoints = append(next.Endpoints, discoveryv1.Endpoint{
						Addresses: []string{pod.Status.PodIP}, Conditions: discoveryv1.EndpointConditions{Ready: &ready},
						TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
					})
				}
			}
			if equality.Semantic.DeepEqual(next.Endpoints, slice.Endpoints) {
				continue
			}
			if next, err = slices.Update(ctx, next, metav1.UpdateOptions{}); err == nil {
				slice = next
			}
		}
	}()
}

// TestRightsScript runs deploy/rbac-up.sh as a user does, and uses the kubeconfig that it writes. The test plays the
// controller that puts a token into the Secret.
func TestRightsScript(t *testing.T) {
	w := newWorld(t)
	for _, tool := range []string{"bash", "jq"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("there is no %s", tool)
		}
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	go w.playTokens(ctx)
	to := filepath.ToSlash(filepath.Join(t.TempDir(), "kube", "config"))
	run := func(args ...string) (string, error) {
		script := exec.CommandContext(ctx, "bash", append([]string{"../../deploy/rbac-up.sh", "--kubeconfig", filepath.ToSlash(shared.api.Kubeconfig)}, args...)...)
		script.Env = append(os.Environ(), "PATH="+filepath.Dir(shared.api.Kubectl)+string(os.PathListSeparator)+os.Getenv("PATH"))
		said, err := script.CombinedOutput()
		return string(said), err
	}
	token := func() string {
		t.Helper()
		config, err := clientcmd.BuildConfigFromFlags("", to)
		if err != nil {
			t.Fatal(err)
		}
		client, err := kubernetes.NewForConfig(config)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.CoreV1().Secrets("").List(ctx, metav1.ListOptions{}); err != nil {
			t.Errorf("list Secrets: %v", err)
		}
		if _, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{}); !apierrors.IsForbidden(err) {
			t.Errorf("list nodes, which vxlet does not need: %v", err)
		}
		return config.BearerToken
	}

	said, err := run("--to", to)
	if err != nil {
		t.Fatalf("%v\n%s", err, said)
	}
	first := token()
	if strings.Contains(said, first) {
		t.Error("the token is printed")
	}
	if is, err := os.Stat(to); err != nil || runtime.GOOS != "windows" && is.Mode().Perm() != 0o600 {
		t.Errorf("the mode of the kubeconfig is %v, %v", is.Mode(), err)
	}
	if said, err := run("--to", to); err != nil || token() != first {
		t.Errorf("once more, it is another token, or %v\n%s", err, said)
	}
	if said, err := run("--to", to, "--renew"); err != nil || token() == first {
		t.Errorf("--renew: it is the same token, or %v\n%s", err, said)
	}
	for what, args := range map[string][]string{
		"inside a git repository":    {"--to", "../../deploy/config"},
		"is the admin's kubeconfig":  {"--to", filepath.ToSlash(shared.api.Kubeconfig)},
		"cannot read the admin's":    {"--to", to, "--kubeconfig", "nowhere"},
		"unknown word: --everything": {"--everything"},
	} {
		if said, err := run(args...); err == nil || !strings.Contains(said, what) {
			t.Errorf("%q: %v\n%s", args, err, said)
		}
	}
}

func (w *world) playTokens(ctx context.Context) {
	secrets := w.kube.CoreV1().Secrets(accountSpace)
	for ; ctx.Err() == nil; time.Sleep(100 * time.Millisecond) {
		secret, err := secrets.Get(ctx, "vxlet-token", metav1.GetOptions{})
		if err != nil || len(secret.Data["token"]) > 0 {
			continue
		}
		file, err := shared.api.Account(ctx, accountSpace, accountName, "")
		if err != nil {
			continue
		}
		if config, err := clientcmd.BuildConfigFromFlags("", file); err == nil {
			secret.Data = map[string][]byte{"token": []byte(config.BearerToken)}
			_, _ = secrets.Update(ctx, secret, metav1.UpdateOptions{})
		}
	}
}
