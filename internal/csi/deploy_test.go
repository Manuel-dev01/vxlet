package csi

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

func deployed(t *testing.T, name string) string {
	t.Helper()
	text, err := os.ReadFile(filepath.Join("..", "..", "deploy", "csi", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(text)
}

func TestTheClasses(t *testing.T) {
	driverText, classText, _ := strings.Cut(deployed(t, "vxlet.yaml"), "\n---\n")
	var driver storagev1.CSIDriver
	var class storagev1.StorageClass
	var snapshots struct {
		metav1.TypeMeta   `json:",inline"`
		metav1.ObjectMeta `json:"metadata"`
		Driver            string `json:"driver"`
		DeletionPolicy    string `json:"deletionPolicy"`
	}
	for text, into := range map[string]any{driverText: &driver, classText: &class, deployed(t, "snapshots.yaml"): &snapshots} {
		if err := yaml.UnmarshalStrict([]byte(text), into); err != nil {
			t.Fatal(err)
		}
	}
	if driver.Kind != "CSIDriver" || driver.Name != DriverName || *driver.Spec.AttachRequired || *driver.Spec.PodInfoOnMount ||
		!slices.Equal(driver.Spec.VolumeLifecycleModes, []storagev1.VolumeLifecycleMode{storagev1.VolumeLifecyclePersistent}) {
		t.Errorf("the CSIDriver is %v", driver)
	}
	if class.Kind != "StorageClass" || class.Name != "vxlet" || class.Provisioner != DriverName ||
		class.Annotations["storageclass.kubernetes.io/is-default-class"] != "true" ||
		*class.VolumeBindingMode != storagev1.VolumeBindingImmediate || !*class.AllowVolumeExpansion ||
		*class.ReclaimPolicy != corev1.PersistentVolumeReclaimDelete || len(class.MountOptions) > 0 {
		t.Errorf("the StorageClass is %v", class)
	}
	if err := known(class.Parameters); err != nil {
		t.Error(err)
	}
	if snapshots.Kind != "VolumeSnapshotClass" || snapshots.APIVersion != "snapshot.storage.k8s.io/v1" || snapshots.Name != "vxlet" ||
		snapshots.Driver != DriverName || snapshots.DeletionPolicy != "Delete" {
		t.Errorf("the VolumeSnapshotClass is %v", snapshots)
	}
}

// The options are those of the versions that the README installs, read in their sources.
func TestTheUnits(t *testing.T) {
	common := []string{"kubeconfig", "retry-interval-max"}
	driver := append([]string{"csi-address", "timeout"}, common...)
	options := map[string][]string{
		"csi-provisioner":     append([]string{"default-fstype"}, driver...),
		"csi-snapshotter":     append([]string{"feature-gates"}, driver...),
		"csi-resizer":         append([]string{"handle-volume-inuse-error"}, driver...),
		"snapshot-controller": append([]string{"feature-gates"}, common...),
	}
	readme := deployed(t, "README.md")
	for name, want := range options {
		text := deployed(t, "vxlet-"+name+".service")
		if !strings.Contains(text, "\nExecStart=/usr/local/lib/vxlet/"+name+" \\\n") || !strings.Contains(readme, " vxlet-"+name) {
			t.Errorf("%s is not started, or not installed", name)
		}
		var got []string
		for _, option := range regexp.MustCompile(`(?m)^ +--([a-z-]+)=(\S+)`).FindAllStringSubmatch(text, -1) {
			got = append(got, option[1])
			if option[1] == "csi-address" && option[2] != "/run/vxlet/csi.sock" || option[1] == "kubeconfig" && option[2] != "/etc/vxlet/kubeconfig" {
				t.Errorf("%s has --%s", name, option[0])
			}
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s has the options %v, want %v", name, got, want)
		}
		if lines := strings.Count(text, " \\\n"); lines != len(want) { // the last line goes on nowhere
			t.Errorf("%s: %d lines go on, for %d options", name, lines, len(want))
		}
	}
}
