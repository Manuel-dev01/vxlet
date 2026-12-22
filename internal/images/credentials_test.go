package images

import (
	"encoding/base64"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func jsonSecret(data string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pull"},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data:       map[string][]byte{corev1.DockerConfigJsonKey: []byte(data)},
	}
}

func cfgSecret(data string) *corev1.Secret {
	return &corev1.Secret{
		Type: corev1.SecretTypeDockercfg,
		Data: map[string][]byte{corev1.DockerConfigKey: []byte(data)},
	}
}

// login is a secret with one entry, whose user name says which it is.
func login(location, user string) *corev1.Secret {
	return jsonSecret(`{"auths":{"` + location + `":{"username":"` + user + `","password":"secret-of-` + user + `"}}}`)
}

func TestLookup(t *testing.T) {
	for _, test := range []struct {
		name      string
		locations []string
		image     string
		want      []string // the locations that match, in order
	}{
		{"host", []string{"quay.io"}, "quay.io/team/app", []string{"quay.io"}},
		{"other host", []string{"quay.io"}, "ghcr.io/team/app", nil},
		{"scheme and version, in the pod's order", []string{"https://quay.io/v2/", "http://quay.io/v1/"}, "quay.io/a", []string{"https://quay.io/v2/", "http://quay.io/v1/"}},
		{"longest path first", []string{"quay.io", "quay.io/team/app", "quay.io/team"}, "quay.io/team/app", []string{"quay.io/team/app", "quay.io/team", "quay.io"}},
		{"other path", []string{"quay.io/other"}, "quay.io/team/app", nil},
		{"a path is a prefix, not a directory", []string{"quay.io/te"}, "quay.io/team/app", []string{"quay.io/te"}},
		{"glob in a label", []string{"*.example.com"}, "eu.example.com/app", []string{"*.example.com"}},
		{"glob is one label", []string{"*.example.com"}, "a.b.example.com/app", nil},
		{"port", []string{"r.example.com:5000"}, "r.example.com:5000/app", []string{"r.example.com:5000"}},
		{"port missing", []string{"r.example.com"}, "r.example.com:5000/app", nil},
		{"port not asked for", []string{"r.example.com:5000"}, "r.example.com/app", nil},
		{"docker login", []string{"https://index.docker.io/v1/"}, "busybox", []string{"https://index.docker.io/v1/"}},
		{"docker.io", []string{"docker.io"}, "busybox", []string{"docker.io"}},
		{"docker.io before index.docker.io", []string{"https://index.docker.io/v1/", "docker.io"}, "busybox", []string{"docker.io"}},
		{"Docker Hub's is for no other", []string{"https://index.docker.io/v1/"}, "quay.io/a", nil},
		{"broken glob", []string{"[.example.com"}, "a.example.com/app", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			var secrets []*corev1.Secret
			for _, location := range test.locations {
				secrets = append(secrets, login(location, location))
			}
			keychain, err := NewPullSecrets(secrets...)
			if err != nil {
				t.Fatal(err)
			}
			repository, err := name.NewRepository(test.image)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, config := range keychain.Lookup(hubName(repository.Name())) {
				got = append(got, config.Username)
			}
			if !slices.Equal(got, test.want) {
				t.Errorf("Lookup(%s) = %q, want %q", test.image, got, test.want)
			}

			first, err := keychain.Resolve(repository)
			if err != nil {
				t.Fatal(err)
			}
			config, err := first.Authorization()
			if err != nil {
				t.Fatal(err)
			}
			if want := slices.Concat(test.want, []string{""})[0]; config.Username != want {
				t.Errorf("Resolve(%s) is of %q, want %q", test.image, config.Username, want)
			}
		})
	}
}

func TestNewPullSecrets(t *testing.T) {
	encode := func(e *base64.Encoding, text string) string { return e.EncodeToString([]byte(text)) }
	for _, test := range []struct {
		name       string
		secret     *corev1.Secret
		user, pass string
		fails      bool
	}{
		{name: "username and password", secret: jsonSecret(`{"auths":{"quay.io":{"username":"u","password":"p"}}}`), user: "u", pass: "p"},
		{name: "auth wins", secret: jsonSecret(`{"auths":{"quay.io":{"username":"x","password":"y","auth":"` + encode(base64.StdEncoding, "us:p:q") + `"}}}`), user: "us", pass: "p:q"},
		{name: "no padding", secret: jsonSecret(`{"auths":{"quay.io":{"auth":"` + encode(base64.RawStdEncoding, "us:pa") + `"}}}`), user: "us", pass: "pa"},
		{name: "dockercfg", secret: cfgSecret(`{"quay.io":{"username":"u","password":"p"}}`), user: "u", pass: "p"},
		{name: "another type", secret: &corev1.Secret{Type: corev1.SecretTypeOpaque, Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{"quay.io":{"username":"u"}}}`)}}},
		{name: "not JSON", secret: jsonSecret(`hunter2`), fails: true},
		{name: "auth without a colon", secret: jsonSecret(`{"auths":{"quay.io":{"auth":"` + encode(base64.StdEncoding, "hunter2") + `"}}}`), fails: true},
		{name: "auth not base64", secret: jsonSecret(`{"auths":{"quay.io":{"auth":"hunter2!"}}}`), fails: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			keychain, err := NewPullSecrets(test.secret)
			if test.fails {
				if err == nil || !strings.Contains(err.Error(), "default/pull") || strings.Contains(err.Error(), "hunter2") {
					t.Fatalf("error %v, want one that names the secret and tells nothing of it", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var user, pass string
			if found := keychain.Lookup("quay.io/app"); len(found) > 0 {
				user, pass = found[0].Username, found[0].Password
			}
			if user != test.user || pass != test.pass {
				t.Errorf("got %q and %q, want %q and %q", user, pass, test.user, test.pass)
			}
		})
	}
}
