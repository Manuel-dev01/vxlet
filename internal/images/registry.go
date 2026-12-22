package images

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	corev1 "k8s.io/api/core/v1"

	modelpb "github.com/Manuel-dev01/vxlet/virtax-go/gen/machine"
)

const (
	tagLife = 10 * time.Minute
	// tagRetry is how long an old answer is used again when the registry cannot give a new one.
	tagRetry = time.Minute
	// tagForgotten is when an answer nobody renewed is dropped.
	tagForgotten = 24 * time.Hour
	askTimeout   = time.Minute
)

// source is an image as the registry has it: one platform's manifest, and the credentials that opened it.
type source struct {
	repository string // such as docker.io/library/busybox
	digest     string // of the platform's manifest
	auth       authn.AuthConfig
	at         time.Time
}

// question is a reference as one set of credentials sees it. The answer and the backoff of one pod are not
// another's when that one has other credentials.
type question struct {
	reference    string
	architecture modelpb.Architecture
	credentials  [sha256.Size]byte
}

// credentials lists what to try for a repository, and one empty entry when there is nothing: no sign-in.
func credentials(ctx context.Context, keychain authn.Keychain, repository name.Repository) ([]authn.AuthConfig, error) {
	none := []authn.AuthConfig{{}}
	if keychain == nil {
		return none, nil
	}
	if several, ok := keychain.(interface {
		Lookup(repository string) []authn.AuthConfig
	}); ok {
		if found := several.Lookup(hubName(repository.Name())); len(found) > 0 {
			return found, nil
		}
		return none, nil
	}
	authenticator, err := authn.Resolve(ctx, keychain, repository)
	if err != nil {
		return nil, err
	}
	config, err := authn.Authorization(ctx, authenticator)
	if err != nil {
		return nil, err
	}
	return []authn.AuthConfig{*config}, nil
}

// fingerprint tells sets of credentials apart. It stays in memory.
func fingerprint(credentials []authn.AuthConfig) [sha256.Size]byte {
	text, err := json.Marshal(credentials)
	if err != nil {
		panic(err) // a list of structs of strings
	}
	return sha256.Sum256(text)
}

// resolve finds the platform manifest of a reference.
func (c *Cache) resolve(
	ctx context.Context, ref name.Reference, q question, policy corev1.PullPolicy, auths []authn.AuthConfig,
) (source, error) {
	digest, byDigest := ref.(name.Digest)
	c.mu.Lock()
	known, ok := c.known[q]
	c.mu.Unlock()
	if policy != corev1.PullAlways {
		if ok && (byDigest || c.now().Sub(known.at) < tagLife) {
			return known, nil
		}
		// A disk made of this very digest says that it is a platform's manifest, without the registry.
		if byDigest && !ok {
			disks, err := c.look(ctx, digest.DigestStr(), q.architecture)
			if err != nil {
				return source{}, err
			}
			if usable, _ := sortOut(disks); len(usable) > 0 {
				return source{repository: hubName(ref.Context().Name()), digest: digest.DigestStr(), auth: auths[0]}, nil
			}
		}
	}

	found, err := c.ask(ctx, ref, q.architecture, auths)
	switch {
	case ctx.Err() != nil:
		return source{}, ctx.Err()
	case err != nil && ok && policy != corev1.PullAlways:
		// The kubelet would not have asked at all, so a registry that is down stops nothing here.
		c.log.Warn("the registry did not answer; the last known digest is used",
			"image", q.reference, "digest", known.digest, "error", err)
		found = known
		found.at = c.now().Add(tagRetry - tagLife)
	case err != nil:
		return source{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for q, s := range c.known {
		if c.now().Sub(s.at) > tagForgotten {
			delete(c.known, q)
		}
	}
	c.known[q] = found
	return found, nil
}

// ask puts a reference to its registry, with each of the credentials until one is good.
func (c *Cache) ask(
	ctx context.Context, ref name.Reference, architecture modelpb.Architecture, auths []authn.AuthConfig,
) (source, error) {
	ctx, cancel := context.WithTimeout(ctx, askTimeout)
	defer cancel()
	var errs []error
	for _, auth := range auths {
		digest, err := c.manifest(ctx, ref, architecture, auth)
		if err == nil {
			return source{repository: hubName(ref.Context().Name()), digest: digest, auth: auth, at: c.now()}, nil
		}
		errs = append(errs, err)
	}
	return source{}, pullError(ref.String(), auths, errors.Join(errs...))
}

// manifest is the digest of the platform's manifest. It asks with HEAD, which Docker Hub does not count as a
// pull; an index is read once, as its digest never means anything else.
func (c *Cache) manifest(
	ctx context.Context, ref name.Reference, architecture modelpb.Architecture, auth authn.AuthConfig,
) (string, error) {
	options := []remote.Option{remote.WithContext(ctx), remote.WithAuth(authenticator(auth))}
	if c.transport != nil {
		options = append(options, remote.WithTransport(c.transport))
	}
	top, err := remote.Head(ref, options...)
	if err != nil {
		// The answer to a HEAD has no reason in it, and some registries do not serve one.
		got, err := remote.Get(ref, options...)
		if err != nil {
			return "", err
		}
		top = &got.Descriptor
	}
	switch {
	case top.MediaType.IsImage():
		return top.Digest.String(), nil
	case !top.MediaType.IsIndex():
		return "", fmt.Errorf("it is of the type %s, which is neither an image nor an index of images", top.MediaType)
	}

	index := ref.Context().Digest(top.Digest.String())
	type platform struct {
		index        string
		architecture modelpb.Architecture
	}
	key := platform{top.Digest.String(), architecture}
	// Whoever waits here with others was let in by the registry itself, with the HEAD above.
	return share(ctx, c, fmt.Sprint("index ", key), askTimeout, func(ctx context.Context) (string, error) {
		if digest, ok := c.platforms.Load(key); ok {
			return digest.(string), nil
		}
		options := append(options, remote.WithContext(ctx))
		got, err := remote.Index(index, options...)
		if err != nil {
			return "", err
		}
		manifest, err := got.IndexManifest()
		if err != nil {
			return "", err
		}
		digest, err := pick(manifest, architecture)
		if err == nil {
			c.platforms.Store(key, digest)
		}
		return digest, err
	})
}

func authenticator(auth authn.AuthConfig) authn.Authenticator {
	if auth == (authn.AuthConfig{}) {
		return authn.Anonymous
	}
	return authn.FromConfig(auth)
}

// pick chooses from an index the manifest that every machine of the architecture can run, and one for newer
// processors only when there is no other.
func pick(index *v1.IndexManifest, architecture modelpb.Architecture) (string, error) {
	want, baseline := "amd64", "v1"
	if architecture == modelpb.Architecture_ARCHITECTURE_ARM64 {
		want, baseline = "arm64", "v8"
	}
	other := ""
	for _, m := range index.Manifests {
		if m.Platform == nil || m.Platform.OS != "linux" || m.Platform.Architecture != want || m.MediaType.IsIndex() {
			continue
		}
		if m.Platform.Variant == "" || m.Platform.Variant == baseline {
			return m.Digest.String(), nil
		}
		if other == "" {
			other = m.Digest.String()
		}
	}
	if other == "" {
		return "", fmt.Errorf("no manifest for linux/%s in the index", want)
	}
	return other, nil
}
