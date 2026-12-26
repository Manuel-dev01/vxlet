package provider

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
	"github.com/Manuel-dev01/vxlet/internal/mapping"
	insidepb "github.com/Manuel-dev01/vxlet/virtax-go/gen/control/inside"
)

func settings(name, uid string, data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID(uid)}, Data: data}
}

// shows gives the pod's container a volume of a ConfigMap at /NAME, and a variable that has to outlive its changes.
func shows(name string, optional bool) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: name}, Optional: proto.Bool(optional)}}})
		main := &pod.Spec.Containers[0]
		main.VolumeMounts = append(main.VolumeMounts, corev1.VolumeMount{Name: name, MountPath: "/" + name})
		main.Env = []corev1.EnvVar{{Name: "STAYS", Value: "yes"}}
	}
}

// filesAt waits until the pod's machine has these files below a directory, and no others there.
func (r *rig) filesAt(pod *corev1.Pod, dir, what string, want map[string]string) {
	r.t.Helper()
	r.until(what, func() bool {
		machine := r.machineOf(pod)
		config, _ := mapping.AgentConfig(machine)
		got := map[string]string{}
		for path, text := range r.cluster.Files(machine.GetId()) {
			for _, bind := range config.Binds {
				if rest, is := strings.CutPrefix(path, bind.From+"/"); is {
					path = bind.Path + "/" + rest
				}
			}
			if strings.HasPrefix(path, dir+"/") {
				got[path] = text
			}
		}
		return maps.Equal(got, want)
	})
}

// An optional ConfigMap comes after the pod, gets a key, loses one, goes, and is made again under its name.
func TestAVolumeGetsAndLosesFiles(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	pod := podOf("web", shows("app", true))
	r.create(pod)
	r.ready(pod)
	r.filesAt(pod, "/app", "there is nothing at first", map[string]string{})

	config := settings("app", "c0c0c0c0-0000-4000-8000-000000000001", map[string]string{"a": "1"})
	put := func(data map[string]string) {
		t.Helper()
		config = config.DeepCopy()
		config.Data = data
		_ = r.configMaps.Update(config)
		if err := r.ConfigMapChanged(t.Context(), config); err != nil {
			t.Fatal(err)
		}
	}
	put(map[string]string{"a": "1"})
	r.filesAt(pod, "/app", "the ConfigMap is there", map[string]string{"/app/a": "1"})
	put(map[string]string{"a": "2", "b": "3"})
	r.filesAt(pod, "/app", "a key is new", map[string]string{"/app/a": "2", "/app/b": "3"})
	put(map[string]string{"b": "3"})
	r.filesAt(pod, "/app", "a key is gone", map[string]string{"/app/b": "3"})

	_ = r.configMaps.Delete(config)
	r.ConfigMapGone(config)
	r.filesAt(pod, "/app", "the ConfigMap is gone", map[string]string{})
	config = settings("app", "c0c0c0c0-0000-4000-8000-000000000002", nil)
	put(map[string]string{"b": "another"})
	r.filesAt(pod, "/app", "another has its name", map[string]string{"/app/b": "another"})

	environment := r.machineOf(pod).GetInside().GetEnvironment()
	if got := environment.GetEnv()["STAYS"].GetValue(); got != "yes" {
		t.Errorf("the variable is %q after all of this", got)
	}
	if is := r.container(pod); is.RestartCount != 0 || !is.Ready {
		t.Errorf("the container was disturbed: %+v", is)
	}
}

// A key goes and comes back while virtax does not take the change: its file was removed by then, and has to come back.
func TestAFileThatIsWantedAgain(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	config := settings("app", "c0c0c0c0-0000-4000-8000-000000000001", map[string]string{"a": "1", "b": "2"})
	_ = r.configMaps.Add(config)
	pod := podOf("web", shows("app", true))
	r.create(pod)
	r.ready(pod)
	r.cluster.Override("Inside.Environment", func(context.Context, proto.Message) (proto.Message, error) {
		return nil, status.Error(codes.Unavailable, "not now")
	})
	for _, data := range []map[string]string{{"b": "2"}, {"a": "1", "b": "2"}} {
		config = config.DeepCopy()
		config.Data = data
		_ = r.configMaps.Update(config)
		if err := r.ConfigMapChanged(t.Context(), config); err != nil {
			t.Fatal(err)
		}
		r.until("the file was removed", func() bool { return len(r.cluster.Calls("Fs.Remove")) > 0 })
	}
	r.cluster.Override("Inside.Environment", nil)
	r.filesAt(pod, "/app", "the file is there again", map[string]string{"/app/a": "1", "/app/b": "2"})
}

// A pod keeps the files of an object that it cannot do without, and gets those of the one that is made anew.
func TestAVolumeThatIsNotOptional(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	config := settings("app", "c0c0c0c0-0000-4000-8000-000000000001", map[string]string{"a": "1"})
	_ = r.configMaps.Add(config)
	pod := podOf("web", shows("app", false))
	r.create(pod)
	r.ready(pod)
	_ = r.configMaps.Delete(config)
	r.ConfigMapGone(config)
	for range 3 {
		r.Wake()
	}
	r.filesAt(pod, "/app", "the files stay", map[string]string{"/app/a": "1"})
	config = settings("app", "c0c0c0c0-0000-4000-8000-000000000002", map[string]string{"a": "new"})
	_ = r.configMaps.Add(config)
	if err := r.ConfigMapChanged(t.Context(), config); err != nil {
		t.Fatal(err)
	}
	r.filesAt(pod, "/app", "the new one's files are there", map[string]string{"/app/a": "new"})
	if n := len(r.cluster.Calls("Fs.Remove")); n != 0 {
		t.Errorf("%d files were removed, and none is gone", n)
	}
}

// A vxlet of before wrote the files right where the container has the volume, and nothing is mounted there. Its machines
// keep them there, or the pod would lose them.
func TestFilesOfAMachineOfBefore(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	config := settings("app", "c0c0c0c0-0000-4000-8000-000000000001", map[string]string{"a": "1", "b": "2"})
	_ = r.configMaps.Add(config)
	pod := podOf("web", shows("app", false))
	r.create(pod)
	r.ready(pod)
	r.stopNow()
	r.workers.Wait()
	machine := r.machineOf(pod)
	agent, _ := mapping.AgentConfig(machine)
	environment, services := machine.GetInside().GetEnvironment(), machine.GetInside().GetServices()
	for _, file := range environment.GetFiles() {
		for _, bind := range agent.Binds {
			if rest, is := strings.CutPrefix(file.GetPath(), bind.From+"/"); is {
				file.Path = bind.Path + "/" + rest
			}
		}
	}
	agent.Binds, agent.Version = nil, agentv1.ConfigVersion
	text, err := json.Marshal(agent)
	if err != nil {
		t.Fatal(err)
	}
	services[0].Config = proto.String(string(text))
	_, err1 := r.api.Inside.Environment(t.Context(), &insidepb.EnvironmentRequest{Machine: machine.GetId(), Environment: environment})
	_, err2 := r.api.Inside.Services(t.Context(), &insidepb.ServicesRequest{Machine: machine.GetId(), Services: services})
	if err := errors.Join(err1, err2); err != nil {
		t.Fatal(err)
	}
	calls := len(r.cluster.Calls("Inside.Environment"))
	r.restart()
	r.ready(pod)
	r.Wake()
	if now := len(r.cluster.Calls("Inside.Environment")); now != calls || len(r.cluster.Calls("Fs.Remove")) != 0 {
		t.Error("its files were touched, and nothing changed")
	}
	config = config.DeepCopy()
	config.Data = map[string]string{"b": "2", "c": "3"}
	_ = r.configMaps.Update(config)
	if err := r.ConfigMapChanged(t.Context(), config); err != nil {
		t.Fatal(err)
	}
	r.filesAt(pod, "/app", "the change is there", map[string]string{"/app/b": "2", "/app/c": "3"})
	for _, file := range r.machineOf(pod).GetInside().GetEnvironment().GetFiles() {
		if strings.HasPrefix(file.GetPath(), agentv1.FilesDir) {
			t.Errorf("%s is where nobody sees it", file.GetPath())
		}
	}
}

// What changed while no controller ran is made up for. Nothing is asked of virtax where nothing changed.
func TestVolumesAfterARestart(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	config := settings("app", "c0c0c0c0-0000-4000-8000-000000000001", map[string]string{"a": "1", "b": "2"})
	_ = r.configMaps.Add(config)
	pod := podOf("web", shows("app", true))
	r.create(pod)
	r.ready(pod)
	r.stopNow()
	r.restart()
	r.ready(pod)
	r.Wake()
	if n := len(r.cluster.Calls("Inside.Environment")); n != 0 {
		t.Errorf("the environment was set %d times, and nothing changed", n)
	}
	r.stopNow()
	config = config.DeepCopy()
	config.Data = map[string]string{"b": "2", "c": "3"}
	_ = r.configMaps.Update(config)
	r.restart()
	r.filesAt(pod, "/app", "the change is made up for", map[string]string{"/app/b": "2", "/app/c": "3"})
}
