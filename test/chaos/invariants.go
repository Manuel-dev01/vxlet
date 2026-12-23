// Package chaos kills vxlet at named and at random moments, starts it again, and checks that it converges.
//
// The tests run the real binary against a real Kubernetes API server (see test/kubeapi) and a fake virtax
// cluster, whose machines run the real agent. The virtax side lives in the test's own process, so it goes on
// while vxlet is dead, as a cluster does.
//
//	KUBEBUILDER_ASSETS=<directory with etcd and kube-apiserver> go test ./test/chaos
package chaos

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/forkscale"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	"github.com/Manuel-dev01/vxlet/internal/state"
	"github.com/Manuel-dev01/vxlet/virtax-go/client"
	clusterpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/cluster"
	diskpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/disk"
	machinepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/machine"
	pointpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/point"
	secretpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/secret"
	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

// The invariants, which hold whenever vxlet has had time to converge.
const (
	// I1: each ReplicaSet has as many pods as it asks for, and all are ready.
	I1 = "I1"
	// I2: each pod has exactly one machine, which its status names. No deleted pod has one, or is still in the API.
	I2 = "I2"
	// I3: each pod has exactly one root disk, the one its machine starts from. No deleted pod has one.
	I3 = "I3"
	// I4: a ReplicaSet has at most one ready-point that is not invalid for a template, and none is being captured
	// for longer than a minute. A point that a single pod starts from goes once that pod is ready, or gone.
	I4 = "I4"
	// I5: the agent of every forked pod has the pod's own identity, of the generation in its configuration.
	I5 = "I5"
	// I6: every agent has the controller's newest Service table.
	I6 = "I6"
	// I7: no deleted pod has a secret store. One that a ready-point still names stays with it: a fork starts with
	// what its point names.
	I7 = "I7"
)

// I8, that the workload's marker goes along into every fork, needs the memory of a real machine. The fake
// cluster has none. bench checks it on a real one.

// Violation is an invariant that does not hold, and where.
type Violation struct{ ID, What string }

func (v Violation) String() string { return v.ID + ": " + v.What }

// Checker looks at a vxlet cluster from outside: it uses only labels, Kubernetes and the agents.
type Checker struct {
	Virtax  *client.Client
	Kube    kubernetes.Interface
	Cluster string // the vxlet cluster
	Node    string // its Kubernetes node
	// Table is the version of the controller's newest Service table, and 0 when none is known. Nothing outside
	// the controller has it but its log.
	Table func() uint64
	// Capturing is how long a capture may take: a minute when 0.
	Capturing time.Duration
}

// seen is all that is looked at, by uid where that says whose it is.
type seen struct {
	pods     map[string]*corev1.Pod
	sets     []appsv1.ReplicaSet
	machines []*clusterpb.Placed
	roots    []*modelpb.Disk
	points   []*modelpb.Point
	stores   []*modelpb.SecretStore
}

func (c *Checker) look(ctx context.Context) (*seen, error) {
	s := &seen{pods: map[string]*corev1.Pod{}}
	pods, err := c.Kube.CoreV1().Pods("").List(ctx, metav1.ListOptions{FieldSelector: "spec.nodeName=" + c.Node})
	if err != nil {
		return nil, err
	}
	for i := range pods.Items {
		s.pods[string(pods.Items[i].UID)] = &pods.Items[i]
	}
	sets, err := c.Kube.AppsV1().ReplicaSets("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	s.sets = sets.Items
	matching := func(role state.Role) *modelpb.Matching {
		return &modelpb.Matching{Labels: state.ForCluster(c.Cluster, role)}
	}
	machines, err := c.Virtax.Machine.List(ctx, &machinepb.ListRequest{Matching: matching(state.RolePod)})
	if err != nil {
		return nil, err
	}
	// The frozen disks of a point have the labels of what they are of, and go with the point.
	disks, err := c.Virtax.Disk.List(ctx, &diskpb.ListRequest{Matching: matching(state.RolePod), Frozen: proto.Bool(false)})
	if err != nil {
		return nil, err
	}
	points, err := c.Virtax.Point.List(ctx, &pointpb.ListRequest{Matching: matching(state.RoleReadyPoint)})
	if err != nil {
		return nil, err
	}
	stores, err := c.Virtax.Secret.ListStores(ctx, &secretpb.ListStoresRequest{Matching: matching(state.RoleSecret)})
	if err != nil {
		return nil, err
	}
	s.machines, s.roots, s.points, s.stores = machines.GetMachines(), disks.GetDisks(), points.GetPoints(), stores.GetStores()
	return s, nil
}

// Check looks once, and gives what does not hold. An error means that it could not look.
func (c *Checker) Check(ctx context.Context) ([]Violation, error) {
	s, err := c.look(ctx)
	if err != nil {
		return nil, err
	}
	var found []Violation
	for _, check := range []func(context.Context, *seen) []Violation{c.replicas, c.machines, c.roots, c.points, c.agents, c.stores} {
		found = append(found, check(ctx, s)...)
	}
	return found, nil
}

// steady is how long the invariants have to hold for. What a controller does twice, it may do late.
const steady = 1500 * time.Millisecond

// Hold waits until all invariants hold and go on holding. After within it gives those that do not.
func (c *Checker) Hold(ctx context.Context, within time.Duration) error {
	var since time.Time
	for end := time.Now().Add(within); ; time.Sleep(100 * time.Millisecond) {
		found, err := c.Check(ctx)
		now := time.Now()
		switch {
		case err != nil || len(found) > 0:
			since = time.Time{}
		case since.IsZero():
			since = now
		case now.Sub(since) >= steady:
			return nil
		}
		if now.After(end) && since.IsZero() {
			text := make([]string, len(found))
			for i, one := range found {
				text[i] = one.String()
			}
			return errors.Join(fmt.Errorf("not converged after %v:\n%s", within, strings.Join(text, "\n")), err)
		}
	}
}

func isReady(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(one corev1.PodCondition) bool {
		return one.Type == corev1.PodReady && one.Status == corev1.ConditionTrue
	})
}

func ended(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

func (c *Checker) replicas(_ context.Context, s *seen) (found []Violation) {
	for _, set := range s.sets {
		var there, ready int
		for _, pod := range s.pods {
			if metav1.IsControlledBy(pod, &set) && pod.DeletionTimestamp == nil && !ended(pod) {
				if there++; isReady(pod) {
					ready++
				}
			}
		}
		if want := int(*set.Spec.Replicas); there != want || ready != want {
			found = append(found, Violation{I1, fmt.Sprintf("the ReplicaSet %s asks for %d pods, and has %d, of which %d are ready", set.Name, want, there, ready)})
		}
	}
	return found
}

// alive says whether a pod is in the API and not on its way out.
func (s *seen) alive(uid string) bool {
	pod := s.pods[uid]
	return pod != nil && pod.DeletionTimestamp == nil
}

func addressOf(machine *clusterpb.Placed) string {
	for _, device := range machine.GetShape().GetDevices() {
		if net := device.GetNet(); net != nil {
			return net.GetAddress()
		}
	}
	return ""
}

func (c *Checker) machines(_ context.Context, s *seen) (found []Violation) {
	say := func(format string, args ...any) { found = append(found, Violation{I2, fmt.Sprintf(format, args...)}) }
	of := map[string][]*clusterpb.Placed{}
	for _, machine := range s.machines {
		uid := machine.GetLabels()[state.LabelPodUID]
		of[uid] = append(of[uid], machine)
		if !s.alive(uid) {
			say("the machine %s (%s) is of the pod %s, which is deleted", machine.GetName(), machine.GetId(), uid)
		}
	}
	for _, uid := range slices.Sorted(maps.Keys(s.pods)) {
		pod, has := s.pods[uid], of[uid]
		switch {
		case pod.DeletionTimestamp != nil:
			say("the pod %s is deleted, and is still in the API", pod.Name)
		case len(has) != 1:
			say("the pod %s has %d machines", pod.Name, len(has))
		case has[0].GetName() != state.PodName(uid):
			say("the machine of the pod %s is called %s", pod.Name, has[0].GetName())
		case ended(pod):
		case has[0].GetPhase() != modelpb.Phase_PHASE_RUNNING || !isReady(pod):
			say("the pod %s is not ready, and its machine is in %v: %+v", pod.Name, has[0].GetPhase(), pod.Status.Conditions)
		case len(pod.Status.ContainerStatuses) != 1 || !strings.HasSuffix(pod.Status.ContainerStatuses[0].ContainerID, "/"+has[0].GetId()):
			say("the status of the pod %s does not name its machine %s", pod.Name, has[0].GetId())
		case pod.Status.PodIP != addressOf(has[0]):
			say("the pod %s says that its address is %q, and it is %s", pod.Name, pod.Status.PodIP, addressOf(has[0]))
		}
	}
	return found
}

func (c *Checker) roots(_ context.Context, s *seen) (found []Violation) {
	say := func(format string, args ...any) { found = append(found, Violation{I3, fmt.Sprintf(format, args...)}) }
	of := map[string][]string{}
	for _, disk := range s.roots {
		uid := disk.GetLabels()[state.LabelPodUID]
		of[uid] = append(of[uid], disk.GetId())
		if !s.alive(uid) {
			say("the disk %s (%s) is of the pod %s, which is deleted", disk.GetName(), disk.GetId(), uid)
		}
	}
	for _, machine := range s.machines {
		uid := machine.GetLabels()[state.LabelPodUID]
		boot := ""
		for _, device := range machine.GetShape().GetDevices() {
			if device.GetBlock().GetName() == "boot" {
				boot = device.GetBlock().GetDisk()
			}
		}
		if s.alive(uid) && (len(of[uid]) != 1 || of[uid][0] != boot) {
			say("the pod %s has the root disks %v, and its machine starts from %s", s.pods[uid].Name, of[uid], boot)
		}
	}
	return found
}

func (c *Checker) points(_ context.Context, s *seen) (found []Violation) {
	say := func(format string, args ...any) { found = append(found, Violation{I4, fmt.Sprintf(format, args...)}) }
	most := c.Capturing
	if most == 0 {
		most = time.Minute
	}
	usable := map[string][]string{}
	for _, point := range s.points {
		has := point.GetLabels()
		if _, invalid := has[forkscale.LabelInvalid]; invalid || point.Failed != nil || point.Doubtful != nil {
			continue
		}
		if fork := has[state.LabelPodFork]; fork == "" {
			key := has[state.LabelRSUID] + "/" + has[state.LabelTemplateHash]
			usable[key] = append(usable[key], point.GetId())
		} else if uid := has[state.LabelPodUID]; !s.alive(uid) || isReady(s.pods[uid]) {
			say("the point %s was made for the pod %s alone, which has no more use for it", point.GetId(), fork)
		}
		if made := point.GetMade().AsTime(); !point.GetReady() && time.Since(made) > most {
			say("the point %s has been in capture since %s", point.GetId(), made.Format(time.RFC3339))
		}
	}
	for _, key := range slices.Sorted(maps.Keys(usable)) {
		if len(usable[key]) > 1 {
			say("the ReplicaSet and template %s have the points %v", key, usable[key])
		}
	}
	return found
}

// agents checks what the agents say of themselves: I5 and I6.
func (c *Checker) agents(ctx context.Context, s *seen) (found []Violation) {
	say := func(id, format string, args ...any) {
		found = append(found, Violation{id, fmt.Sprintf(format, args...)})
	}
	var newest uint64
	if c.Table != nil {
		newest = c.Table()
	}
	if newest == 0 {
		say(I6, "the controller has made no Service table")
	}
	for _, machine := range s.machines {
		has := machine.GetLabels()
		if machine.GetPhase() != modelpb.Phase_PHASE_RUNNING || !s.alive(has[state.LabelPodUID]) {
			continue // what is wrong with that is said by I2
		}
		asking, cancel := context.WithTimeout(ctx, 5*time.Second)
		status, err := agentv1.NewAgentClient(c.Virtax.GuestConn(machine.GetId(), agentv1.ServiceName)).Status(asking, &agentv1.StatusRequest{})
		cancel()
		if err != nil {
			say(I6, "the agent of the pod %s does not answer: %v", has[state.LabelPod], err)
			continue
		}
		if status.GetTableVersion() != newest {
			say(I6, "the agent of the pod %s has the Service table %d, and the newest is %d", has[state.LabelPod], status.GetTableVersion(), newest)
		}
		if has[state.LabelForkedFrom] == "" {
			continue
		}
		config, _ := mapping.AgentConfig(machine)
		switch {
		case config.Pod.UID != has[state.LabelPodUID]:
			say(I5, "the fork %s has the configuration of the pod %s", has[state.LabelPod], config.Pod.Name)
		case !status.GetReidentified() || status.GetGeneration() != config.Generation:
			say(I5, "the agent of the fork %s has the generation %d (reidentified: %t), and its configuration has %d",
				has[state.LabelPod], status.GetGeneration(), status.GetReidentified(), config.Generation)
		}
	}
	return found
}

func (c *Checker) stores(_ context.Context, s *seen) (found []Violation) {
	held := map[string]bool{}
	for _, point := range s.points {
		has := point.GetLabels()
		if held[has[state.LabelSourceUID]] = true; has[state.LabelPodFork] == "" { // or it is the pod's that starts from it
			held[has[state.LabelPodUID]] = true
		}
	}
	for _, store := range s.stores {
		uid := store.GetLabels()[state.LabelPodUID]
		if uid != "" && !s.alive(uid) && !held[uid] {
			found = append(found, Violation{I7, fmt.Sprintf("the store %s is of the pod %s, which is deleted", store.GetName(), uid)})
		}
	}
	return found
}
