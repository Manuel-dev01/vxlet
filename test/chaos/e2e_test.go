package chaos

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
	"github.com/Manuel-dev01/vxlet/virtax-go/testing/fakecontrol"
)

// kubectl runs the kubectl that came with the API server.
func (w *world) kubectl(input string, args ...string) (string, error) {
	w.Helper()
	ctx, cancel := context.WithTimeout(w.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, shared.api.Kubectl, append([]string{"--kubeconfig=" + shared.api.Kubeconfig, "--namespace=" + w.namespace}, args...)...)
	cmd.Stdin = strings.NewReader(input)
	said, err := cmd.CombinedOutput()
	return string(said), err
}

// The plain way of things, with nothing killed: what a user does with a cluster.
func TestEndToEnd(t *testing.T) {
	w := newWorld(t)
	vxlet := w.start()

	w.until("the node is Ready", func() bool {
		node, err := w.kube.CoreV1().Nodes().Get(w.Context(), nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		for _, one := range node.Status.Conditions {
			if one.Type == corev1.NodeReady && one.Status == corev1.ConditionTrue {
				return true
			}
		}
		return false
	})
	w.until("the node has a lease", func() bool {
		lease, err := w.kube.CoordinationV1().Leases("kube-node-lease").Get(w.Context(), nodeName, metav1.GetOptions{})
		return err == nil && lease.Spec.RenewTime != nil
	})

	w.pod("web")
	w.ready("web")
	w.converges()
	if pod := w.get("web"); pod.Status.Phase != corev1.PodRunning || pod.Status.QOSClass != corev1.PodQOSBestEffort {
		t.Errorf("the pod's status is %+v", pod.Status)
	}

	machine := w.machineOf("web").GetId()
	w.fake.Log(machine, insidepb.Line_STREAM_OUTPUT, "hello")
	log, err := w.kube.CoreV1().Pods(w.namespace).GetLogs("web", &corev1.PodLogOptions{}).DoRaw(w.Context())
	if err != nil || string(log) != "hello\n" {
		t.Errorf("the log is %q, %v", log, err)
	}
	if shared.api.Kubectl == "" {
		t.Log("there is no kubectl beside the API server, so it is not tried")
	} else {
		w.fake.OnExec(func(_ context.Context, c fakecontrol.Command) (fakecontrol.Ran, error) {
			return fakecontrol.Ran{Output: append([]byte(strings.Join(c.Args, " ")+": "), c.Input...), Code: 7}, nil
		})
		if said, err := w.kubectl("", "logs", "web"); err != nil || said != "hello\n" {
			t.Errorf("kubectl logs says %q, %v", said, err)
		}
		if said, err := w.kubectl("typed", "exec", "-i", "web", "--", "wc", "-c"); err == nil || !strings.HasPrefix(said, "wc -c: typed") || !strings.Contains(said, "exit code 7") {
			t.Errorf("kubectl exec says %q, %v", said, err)
		}
	}

	began := time.Now()
	w.remove("web")
	w.until("the pod is gone", func() bool { return w.get("web") == nil })
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("a pod whose machine stops at once stayed in the API for %v, as if its time to stop had to pass", took.Round(time.Second))
	}
	w.converges()
	if left := w.machines(); len(left) != 0 {
		t.Errorf("the pod is gone, and its machine is not: %v", left)
	}

	w.deploy("api", 1)
	w.converges()
	w.scale("api", 5)
	w.converges()
	if forks := w.forks(); forks != 4 {
		t.Errorf("%d of 5 replicas were forked, want 4", forks)
	}
	w.scale("api", 2)
	w.converges()

	if lines := vxlet.errors(); len(lines) != 0 {
		t.Errorf("vxlet logged errors: %q", lines)
	}
}

// vxlet writes the status of a pod and nothing else of it. What somebody puts on the pod just then stays, such as
// the request for a move.
func TestStatusLeavesTheRest(t *testing.T) {
	w := newWorld(t)
	w.start()
	const pods, notes = 12, 60
	var all sync.WaitGroup
	for i := range pods {
		name := fmt.Sprint("web-", i)
		w.pod(name)
		all.Go(func() {
			for n := range notes { // through the time in which its status changes
				patch := fmt.Sprintf(`{"metadata":{"annotations":{"note-%d":"here"}}}`, n)
				if _, err := w.kube.CoreV1().Pods(w.namespace).Patch(w.Context(), name, types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	all.Wait()
	w.converges()
	for i := range pods {
		has := w.get(fmt.Sprint("web-", i)).Annotations
		for n := range notes {
			if has[fmt.Sprint("note-", n)] == "" {
				t.Errorf("the pod web-%d has lost its annotation note-%d", i, n)
			}
		}
	}
}
