// Package vke2e runs virtual-kubelet's own test suite for providers against a cluster where vxlet runs:
//
//	go test ./test/vk-e2e -v -count=1 -timeout 40m -args --kubeconfig ~/.kube/config-vxlet-dev
//
// TestPodLifecycleGracefulDelete fails now and then with nginx: its start script ignores SIGQUIT, the image's stop
// signal, so a pod that is deleted while the script runs takes all of its grace. It does under podman too.
//
// No test is skipped. Without --kubeconfig there is nothing to run against, and the whole is.
package vke2e

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/test/e2e"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

var (
	kubeconfig = flag.String("kubeconfig", "", "the `file` that opens the Kubernetes API")
	namespace  = flag.String("namespace", "vxlet-vk-e2e", "the `namespace` for the suite's pods; it is made, and removed at the end")
	nodeName   = flag.String("node-name", "virtax-amd64", "the `node` to test")
	image      = flag.String("image", "docker.io/library/nginx:1.29-alpine", "the `image` that runs in place of the suite's foo, bar and baz")
	patience   = flag.Duration("watch-timeout", 2*time.Minute, "how `long` the suite waits for each thing")
)

// policy names the admission policy that puts the image in. The suite was written for a provider that runs nothing:
// its pods have the images foo, bar and baz, which no registry has.
const policy = "vxlet-vk-e2e-images"

func TestEndToEnd(t *testing.T) {
	if *kubeconfig == "" {
		t.Skip("needs a cluster: --kubeconfig")
	}
	config, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	kube, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithoutCancel(t.Context()) // Teardown is not to be cut off
	e2e.NewEndToEndTestSuite(e2e.EndToEndTestSuiteConfig{
		Kubeconfig: *kubeconfig, Namespace: *namespace, NodeName: *nodeName, WatchTimeout: *patience,
		Setup:          func() error { return setup(ctx, kube) },
		Teardown:       func() error { return teardown(ctx, kube) },
		ShouldSkipTest: func(string) bool { return false },
	}).Run(t)
}

// setup makes the namespace and has its pods get an image that is there. It ends once a pod could be made.
func setup(ctx context.Context, kube kubernetes.Interface) error {
	_, err := kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: *namespace}}, metav1.CreateOptions{})
	if err != nil {
		return err // one that is there already may be somebody's, and would be removed at the end
	}
	of, always := metav1.ObjectMeta{Name: policy}, admissionv1.Fail
	_, err = kube.AdmissionregistrationV1().MutatingAdmissionPolicies().Create(ctx, &admissionv1.MutatingAdmissionPolicy{
		ObjectMeta: of,
		Spec: admissionv1.MutatingAdmissionPolicySpec{
			FailurePolicy: &always, ReinvocationPolicy: admissionv1.NeverReinvocationPolicy,
			MatchConstraints: &admissionv1.MatchResources{
				NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: *namespace}},
				ResourceRules: []admissionv1.NamedRuleWithOperations{{RuleWithOperations: admissionv1.RuleWithOperations{
					Operations: []admissionv1.OperationType{admissionv1.Create},
					Rule:       admissionv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"pods"}},
				}}},
			},
			Mutations: []admissionv1.Mutation{{
				PatchType: admissionv1.PatchTypeApplyConfiguration,
				ApplyConfiguration: &admissionv1.ApplyConfiguration{Expression: fmt.Sprintf(
					`Object{spec: Object.spec{containers: object.spec.containers.filter(c, c.image in ['foo', 'bar', 'baz']).map(c, Object.spec.containers{name: c.name, image: %q})}}`, *image)},
			}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return errors.Join(err, teardown(ctx, kube))
	}
	_, err = kube.AdmissionregistrationV1().MutatingAdmissionPolicyBindings().Create(ctx, &admissionv1.MutatingAdmissionPolicyBinding{
		ObjectMeta: of, Spec: admissionv1.MutatingAdmissionPolicyBindingSpec{PolicyName: policy},
	}, metav1.CreateOptions{})
	if err != nil {
		return errors.Join(err, teardown(ctx, kube))
	}

	why := errors.New("the API server did not apply the policy for the images")
	for end := time.Now().Add(time.Minute); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		pod, err := kube.CoreV1().Pods(*namespace).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "try"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "foo"}}},
		}, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
		if err == nil && pod.Spec.Containers[0].Image == *image {
			return nil
		}
		if err != nil {
			why = err // such as that the namespace has no service account yet
		}
	}
	return errors.Join(why, teardown(ctx, kube))
}

func teardown(ctx context.Context, kube kubernetes.Interface) error {
	admission := kube.AdmissionregistrationV1()
	failed := []error{
		admission.MutatingAdmissionPolicyBindings().Delete(ctx, policy, metav1.DeleteOptions{}),
		admission.MutatingAdmissionPolicies().Delete(ctx, policy, metav1.DeleteOptions{}),
		kube.CoreV1().Namespaces().Delete(ctx, *namespace, metav1.DeleteOptions{}),
	}
	for i, err := range failed {
		if apierrors.IsNotFound(err) {
			failed[i] = nil
		}
	}
	return errors.Join(failed...)
}
