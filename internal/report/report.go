// Package report is what vxlet tells of itself in the Kubernetes API: the ConfigMap vxlet-system/vxlet-status.
// The controller of each node writes a key of its own there, and the kubectl plugin reads them all, so that it
// needs no way to virtax.
package report

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// Where the status is.
const (
	Namespace = "vxlet-system"
	Name      = "vxlet-status"
)

// suffix ends the key of a node, after its name.
const suffix = ".json"

// Status is what one node's controller tells.
type Status struct {
	WrittenAt time.Time `json:"writtenAt"` // the Writer sets it
	Cluster   string    `json:"cluster"`   // the vxlet cluster's name
	Node      string    `json:"node"`      // the Writer sets it
	Version   string    `json:"version"`   // vxlet's

	Pods   []Pod   `json:"pods"`
	Points []Point `json:"points"`
	// Moves are the last ones, the latest first.
	Moves []Move `json:"moves"`

	// PodsLeftOut and PointsLeftOut count those that had no room. The Writer sets them.
	PodsLeftOut   int `json:"podsLeftOut,omitempty"`
	PointsLeftOut int `json:"pointsLeftOut,omitempty"`
}

// Pod is a pod and the machine it runs in.
type Pod struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
	Machine   string `json:"machine,omitempty"` // its id; empty until it is made
	Worker    string `json:"worker,omitempty"`
	Phase     string `json:"phase,omitempty"` // the machine's, such as running
	// ForkedFrom is the pod whose memory it started from.
	ForkedFrom string `json:"forkedFrom,omitempty"`
	// Prime is how its vxlet.dev/prime command went: waiting, ok, failed, late, skipped, or no when its container was
	// started again before. It is empty for a pod without one, or that was not forked.
	Prime string `json:"prime,omitempty"`
	// PrimeAt is since when that is so, in whole seconds.
	PrimeAt time.Time `json:"primeAt,omitzero"`
}

// Point is a ready-point: the memory that the new pods of a ReplicaSet start from.
type Point struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Namespace   string `json:"namespace"`
	ReplicaSet  string `json:"replicaSet"`
	State       string `json:"state"`
	MemoryBytes uint64 `json:"memoryBytes"`
	// PinnedOn are the workers that have all of the point on their own disk, of the Workers that could.
	PinnedOn []string `json:"pinnedOn,omitempty"`
	Workers  int      `json:"workers,omitempty"`
	// Forks is how many of the pods that are there now were started from it.
	Forks  int       `json:"forks"`
	MadeAt time.Time `json:"madeAt"`
	Why    string    `json:"why,omitempty"` // it failed or must not be used
}

// Move is a move of a pod's machine that is over.
type Move struct {
	Namespace string `json:"namespace"`
	Pod       string `json:"pod"`
	From      string `json:"from"`
	To        string `json:"to"`
	// HeldStillMS is how long the machine stood still, and absent when nobody heard.
	HeldStillMS *int64    `json:"heldStillMs,omitempty"`
	At          time.Time `json:"at"`
	Error       string    `json:"error,omitempty"` // why it was not moved
}

// StaleAfter is the age from which a status says that its controller does not write any more: one that lives
// writes at least once a minute.
const StaleAfter = 2 * time.Minute

// Stale says whether the status is so old that what it tells may no longer hold.
func (s *Status) Stale(now time.Time) bool { return now.Sub(s.WrittenAt) > StaleAfter }

// Report is the status of all nodes.
type Report struct {
	Nodes []Status `json:"nodes"` // by name
	// Unreadable are the keys that hold no status, with the reason. The other nodes' are good all the same.
	Unreadable map[string]string `json:"unreadable,omitempty"`
}

// Read reads the status of all nodes. The error is a NotFound of the Kubernetes API when none was ever written.
func Read(ctx context.Context, kube kubernetes.Interface) (Report, error) {
	object, err := kube.CoreV1().ConfigMaps(Namespace).Get(ctx, Name, metav1.GetOptions{})
	if err != nil {
		return Report{}, err
	}
	return parse(object.Data), nil
}

func parse(data map[string]string) Report {
	report := Report{Nodes: []Status{}}
	for _, key := range slices.Sorted(maps.Keys(data)) {
		node, ours := strings.CutSuffix(key, suffix)
		if !ours {
			continue // somebody's note
		}
		var status Status
		err := json.Unmarshal([]byte(data[key]), &status)
		if err == nil && status.Node != node {
			err = errors.New("it does not name its node")
		}
		if err != nil {
			if report.Unreadable == nil {
				report.Unreadable = map[string]string{}
			}
			report.Unreadable[key] = err.Error()
			continue
		}
		report.Nodes = append(report.Nodes, status)
	}
	return report
}
