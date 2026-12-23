package report

import (
	"cmp"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const (
	// every is how often the status is looked at.
	every = 5 * time.Second
	// atLeast is how often it is written when nothing in it changes. A reader can tell by it that the controller
	// lives.
	atLeast = time.Minute
	// callTime is how long one look, with its writing, may take.
	callTime = 15 * time.Second

	// room is for the points and the pods of one node, in bytes. A ConfigMap holds 1 MiB, and two nodes write to
	// this one.
	room = 400 << 10
	// maxMoves is how many moves are told of, and maxText how many bytes of an error.
	maxMoves = 20
	maxText  = 512
)

// Writer keeps the status of one node in the Kubernetes API.
type Writer struct {
	kube   kubernetes.Interface
	node   string
	status func(context.Context) (Status, error)
	log    *slog.Logger

	last    string    // what was written, without its time
	wrote   time.Time // when
	failing bool      // the last try failed, and that was logged
}

// NewWriter makes the Writer of a node. status is asked every 5 s, from one goroutine, for what is so now. Its
// lists may be in any order, and are left as they are.
func NewWriter(kube kubernetes.Interface, node string, status func(context.Context) (Status, error), log *slog.Logger) *Writer {
	return &Writer{kube: kube, node: node, status: status, log: log}
}

// Run writes until ctx ends, and returns its error. A write that fails is logged and tried again: the pods do
// not depend on it.
func (w *Writer) Run(ctx context.Context) error {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		err := w.write(ctx)
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case err != nil && !w.failing:
			w.log.Warn("the status for kubectl vxlet cannot be written, and is tried again", "error", err)
		case err == nil && w.failing:
			w.log.Info("the status for kubectl vxlet is written again")
		}
		w.failing = err != nil
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// write brings the status up to date, when it has changed or its time has come.
func (w *Writer) write(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	status, err := w.status(ctx)
	if err != nil {
		return err
	}
	now := time.Now()
	status = trim(status)
	status.Node, status.WrittenAt = w.node, time.Time{}
	content, err := json.Marshal(status)
	if err != nil {
		return err
	}
	if string(content) == w.last && now.Sub(w.wrote) < atLeast {
		return nil
	}
	status.WrittenAt = now.UTC().Truncate(time.Second)
	text, err := json.Marshal(status)
	if err != nil {
		return err
	}
	if err := w.put(ctx, string(text)); err != nil {
		return err
	}
	w.last, w.wrote = string(content), now
	return nil
}

// put writes the node's own key and no other, so that two controllers do not undo each other's.
func (w *Writer) put(ctx context.Context, text string) error {
	data := map[string]string{w.node + suffix: text}
	body, err := json.Marshal(map[string]any{"data": data})
	if err != nil {
		return err
	}
	objects := w.kube.CoreV1().ConfigMaps(Namespace)
	patch := func() error {
		_, err := objects.Patch(ctx, Name, types.MergePatchType, body, metav1.PatchOptions{})
		return err
	}
	create := func() error {
		_, err := objects.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: Name}, Data: data}, metav1.CreateOptions{})
		return err
	}
	if err := patch(); !apierrors.IsNotFound(err) {
		return err
	}
	err = create()
	if apierrors.IsNotFound(err) { // the namespace is missing too
		_, err = w.kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: Namespace}}, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
		err = create()
	}
	if apierrors.IsAlreadyExists(err) { // the other node's controller was faster
		return patch()
	}
	return err
}

// trim puts a status in order, so that the same content is the same text, and cuts it to its room. The points come
// before the pods: they are few, and no other object of the Kubernetes API tells of them.
func trim(s Status) Status {
	s.Points = slices.SortedFunc(slices.Values(s.Points), func(a, b Point) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.ReplicaSet, b.ReplicaSet), cmp.Compare(a.ID, b.ID))
	})
	for i := range s.Points {
		s.Points[i].PinnedOn = slices.Sorted(slices.Values(s.Points[i].PinnedOn))
		s.Points[i].Why = short(s.Points[i].Why)
	}
	s.Pods = slices.SortedFunc(slices.Values(s.Pods), func(a, b Pod) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name), cmp.Compare(a.UID, b.UID))
	})
	for i := range s.Pods {
		s.Pods[i].Stores = slices.Sorted(slices.Values(s.Pods[i].Stores))
	}
	s.Moves = slices.SortedFunc(slices.Values(s.Moves), func(a, b Move) int {
		return cmp.Or(b.At.Compare(a.At), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Pod, b.Pod))
	})
	s.Moves = append([]Move{}, s.Moves[:min(len(s.Moves), maxMoves)]...)
	for i := range s.Moves {
		s.Moves[i].Error = short(s.Moves[i].Error)
	}
	left := room
	s.Points, s.PointsLeftOut = fit(s.Points, &left)
	s.Pods, s.PodsLeftOut = fit(s.Pods, &left)
	return s
}

// fit keeps the first items that there is room for, and counts the others. The list is never nil: that is null in
// JSON, which readers trip over.
func fit[T any](items []T, left *int) (kept []T, out int) {
	kept = []T{}
	for i, item := range items {
		text, err := json.Marshal(item)
		if err != nil { // not with these types
			return kept, len(items) - i
		}
		if *left -= len(text) + 1; *left < 0 {
			return kept, len(items) - i
		}
		kept = append(kept, item)
	}
	return kept, 0
}

func short(text string) string {
	if len(text) <= maxText {
		return text
	}
	return strings.ToValidUTF8(text[:maxText], "") + "…"
}
