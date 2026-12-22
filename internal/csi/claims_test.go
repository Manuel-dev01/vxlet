package csi

import (
	"errors"
	"maps"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Manuel-dev01/vxlet/internal/mapping"
)

func TestClaimDisks(t *testing.T) {
	yes, block := true, corev1.PersistentVolumeBlock
	wants := func(volume, claim string) corev1.Volume {
		return corev1.Volume{Name: volume, VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim},
		}}
	}
	type world struct {
		pod     *corev1.Pod
		claims  map[string]*corev1.PersistentVolumeClaim
		volumes map[string]*corev1.PersistentVolume
	}
	bind := func(w world, claim, disk string) {
		uid := types.UID("uid-" + claim)
		w.claims[claim] = &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: claim, UID: uid},
			Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-" + claim},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		}
		w.volumes["pv-"+claim] = &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-" + claim},
			Spec: corev1.PersistentVolumeSpec{
				ClaimRef:               &corev1.ObjectReference{Name: claim, UID: uid},
				PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "vxlet.dev", VolumeHandle: disk}},
			},
		}
	}
	for _, test := range []struct {
		what    string
		change  func(world)
		message string // of the error; none when it is empty
		waiting bool
		disks   map[string]string
	}{
		{"both bound", func(world) {}, "", false, map[string]string{"data": "dsk_1", "web-scratch": "dsk_2"}},
		{"no claims", func(w world) { w.pod.Spec.Volumes = w.pod.Spec.Volumes[:1] }, "", false, map[string]string{}},
		{"no such claim", func(w world) { delete(w.claims, "data") }, `"data" not found`, true, nil},
		{"pending", func(w world) { w.claims["data"].Status.Phase = corev1.ClaimPending }, `"data" is not bound yet`, true, nil},
		{"no volume named", func(w world) { w.claims["data"].Spec.VolumeName = "" }, `"data" is not bound yet`, true, nil},
		{"lost", func(w world) { w.claims["data"].Status.Phase = corev1.ClaimLost }, "has lost", true, nil},
		{"no such volume", func(w world) { delete(w.volumes, "pv-data") }, `"pv-data", which was not found`, true, nil},
		{"another claim's volume", func(w world) { w.volumes["pv-data"].Spec.ClaimRef.UID = "older" }, "another claim's", true, nil},
		{"a volume of nobody", func(w world) { w.volumes["pv-data"].Spec.ClaimRef = nil }, "another claim's", true, nil},
		{"another driver", func(w world) { w.volumes["pv-data"].Spec.CSI.Driver = "ebs.csi.aws.com" }, "not a volume of vxlet.dev", false, nil},
		{"no driver", func(w world) { w.volumes["pv-data"].Spec.CSI = nil }, "not a volume of vxlet.dev", false, nil},
		{"raw", func(w world) { w.volumes["pv-data"].Spec.VolumeMode = &block }, "raw block volume", false, nil},
		{"no disk", func(w world) { w.volumes["pv-data"].Spec.CSI.VolumeHandle = "" }, "names no disk", false, nil},
		{"twice", func(w world) { w.pod.Spec.Volumes = append(w.pod.Spec.Volumes, wants("again", "data")) }, "wanted by two volumes", false, nil},
		{"one disk of two claims", func(w world) {
			bind(w, "other", "dsk_1")
			w.pod.Spec.Volumes = append(w.pod.Spec.Volumes, wants("other", "other"))
		}, `"data" and "other" are of one disk, dsk_1`, false, nil},
		{"somebody's claim of the ephemeral name", func(w world) { w.claims["web-scratch"].OwnerReferences = nil }, "not made for this pod", true, nil},
	} {
		w := world{
			pod: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "web", UID: "uid-web"}, Spec: corev1.PodSpec{Volumes: []corev1.Volume{
				{Name: "cache", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				wants("db", "data"),
				{Name: "scratch", VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{}}},
			}}},
			claims: map[string]*corev1.PersistentVolumeClaim{}, volumes: map[string]*corev1.PersistentVolume{},
		}
		bind(w, "data", "dsk_1")
		bind(w, "web-scratch", "dsk_2")
		w.claims["web-scratch"].OwnerReferences = []metav1.OwnerReference{{Kind: "Pod", Name: "web", UID: "uid-web", Controller: &yes}}
		test.change(w)
		disks, err := ClaimDisks(w.pod, w.claims, w.volumes)
		if test.message == "" {
			if err != nil || !maps.Equal(disks, test.disks) {
				t.Errorf("%s: %v, %v", test.what, disks, err)
			}
			continue
		}
		refused, ok := errors.AsType[*mapping.Error](err)
		if !ok || disks != nil || refused.Reason == "" || refused.Waiting != test.waiting || !strings.Contains(refused.Message, test.message) {
			t.Errorf("%s: %v, %#v", test.what, disks, err)
		}
	}
}
