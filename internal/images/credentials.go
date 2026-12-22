package images

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"path"
	"slices"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	corev1 "k8s.io/api/core/v1"
)

// PullSecrets is a keychain made from the imagePullSecrets of a pod. It finds the credentials of an image
// as the kubelet does (k8s.io/kubernetes/pkg/credentialprovider, v1.37.1). That is not what
// go-containerregistry's own keychain does: a host may hold a * in any of its labels, a path is a prefix,
// and one image may have several credentials, which are tried in order.
type PullSecrets struct {
	entries []entry
}

type entry struct {
	location string // host[:port][/path]
	config   authn.AuthConfig
}

// NewPullSecrets reads secrets of the types kubernetes.io/dockerconfigjson and kubernetes.io/dockercfg.
// Secrets of other types are left out. As with the kubelet, one that cannot be read spoils them all.
func NewPullSecrets(secrets ...*corev1.Secret) (*PullSecrets, error) {
	p := &PullSecrets{}
	for _, secret := range secrets {
		var auths map[string]dockerAuth
		var err error
		switch data := secret.Data; {
		case secret.Type == corev1.SecretTypeDockerConfigJson && len(data[corev1.DockerConfigJsonKey]) > 0:
			var file struct {
				Auths map[string]dockerAuth `json:"auths"`
			}
			err = json.Unmarshal(data[corev1.DockerConfigJsonKey], &file)
			auths = file.Auths
		case secret.Type == corev1.SecretTypeDockercfg && len(data[corev1.DockerConfigKey]) > 0:
			err = json.Unmarshal(data[corev1.DockerConfigKey], &auths)
		}
		if err != nil {
			// The cause can quote what the secret holds, so it is not told.
			return nil, fmt.Errorf("the pull secret %s/%s is not a docker configuration", secret.Namespace, secret.Name)
		}
		// Two keys can mean the same place, so their order has to be the same each time.
		for _, key := range slices.Sorted(maps.Keys(auths)) {
			if at, ok := location(key); ok {
				p.entries = append(p.entries, entry{at, authn.AuthConfig(auths[key])})
			}
		}
	}
	// In reverse order a longer path comes before a shorter one. Secrets with the same place stay in the
	// order the pod names them.
	slices.SortStableFunc(p.entries, func(a, b entry) int { return strings.Compare(b.location, a.location) })
	return p, nil
}

// location is the place a key of a docker configuration speaks of. The API versions /v1/ and /v2/ stand for
// the host itself.
func location(key string) (string, bool) {
	if !strings.HasPrefix(key, "https://") && !strings.HasPrefix(key, "http://") {
		key = "https://" + key
	}
	parsed, err := url.Parse(key)
	if err != nil {
		return "", false
	}
	at := parsed.Path
	if strings.HasPrefix(at, "/v1/") || strings.HasPrefix(at, "/v2/") {
		at = at[len("/v1"):]
	}
	if at == "/" {
		at = ""
	}
	return parsed.Host + at, true
}

// Lookup gives the credentials for a repository such as docker.io/library/busybox, the best match first.
func (p *PullSecrets) Lookup(repository string) []authn.AuthConfig {
	var found, hub []authn.AuthConfig
	for _, e := range p.entries {
		if covers(e.location, repository) {
			found = append(found, e.config)
		}
		if e.location == name.DefaultRegistry {
			hub = append(hub, e.config)
		}
	}
	if len(found) == 0 && strings.HasPrefix(repository, "docker.io/") {
		return hub // docker login writes index.docker.io for docker.io
	}
	return found
}

func covers(location, repository string) bool {
	host, prefix := splitHost(location)
	target, repo := splitHost(repository)
	hostName, port := splitPort(host)
	targetName, targetPort := splitPort(target)
	labels, targetLabels := strings.Split(hostName, "."), strings.Split(targetName, ".")
	if port != targetPort || len(labels) != len(targetLabels) || !strings.HasPrefix(repo, prefix) {
		return false
	}
	for i, label := range labels {
		if matched, err := path.Match(label, targetLabels[i]); err != nil || !matched {
			return false
		}
	}
	return true
}

// splitHost cuts before the first slash, which stays with the path.
func splitHost(location string) (host, rest string) {
	if i := strings.IndexByte(location, '/'); i >= 0 {
		return location[:i], location[i:]
	}
	return location, ""
}

func splitPort(host string) (string, string) {
	if name, port, err := net.SplitHostPort(host); err == nil {
		return name, port
	}
	return host, ""
}

// Resolve makes PullSecrets an authn.Keychain, which has room for one answer: the best match.
func (p *PullSecrets) Resolve(target authn.Resource) (authn.Authenticator, error) {
	found := p.Lookup(hubName(target.String()))
	if len(found) == 0 {
		return authn.Anonymous, nil
	}
	return authn.FromConfig(found[0]), nil
}

// dockerAuth is an entry of a docker configuration. As in Kubernetes, auth wins over username and password,
// and the tokens a docker client may keep there are not read.
type dockerAuth authn.AuthConfig

func (a *dockerAuth) UnmarshalJSON(data []byte) error {
	var fields struct{ Username, Password, Auth string }
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	a.Username, a.Password = fields.Username, fields.Password
	if fields.Auth == "" {
		return nil
	}
	encoding := base64.RawStdEncoding
	if strings.HasSuffix(strings.TrimSpace(fields.Auth), "=") {
		encoding = base64.StdEncoding
	}
	decoded, err := encoding.DecodeString(fields.Auth)
	if err != nil {
		return err
	}
	var ok bool
	if a.Username, a.Password, ok = strings.Cut(string(decoded), ":"); !ok {
		return errors.New("auth is not username:password")
	}
	return nil
}

// hubName writes Docker Hub's name as Kubernetes and virtax do. go-containerregistry says index.docker.io.
func hubName(repository string) string {
	if rest, ok := strings.CutPrefix(repository, name.DefaultRegistry+"/"); ok {
		return "docker.io/" + rest
	}
	return repository
}
