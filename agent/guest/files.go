package guest

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// The agent's own files. RunDir is expected to be a tmpfs, so that a fork finds the files in its
// memory and a boot does not; each file says its boot all the same.
const (
	RunDir       = "/run/vxlet"
	readyFile    = RunDir + "/ready"
	heldFile     = RunDir + "/held"
	ownerFile    = "/var/lib/vxlet/owner.json" // on the disk, for a boot after a fork
	identityFile = RunDir + "/identity.json"
	tableFile    = RunDir + "/table.pb"
	backingDir   = "/var/lib/vxlet/empty-dirs"
)

// put writes a file whole. Someone who reads it meanwhile sees the old one or the new one, except
// where a rename is not possible, as over a file that is itself a mount.
func put(path string, content []byte, mode fs.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	draft, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer os.Remove(draft.Name())
	_, err = draft.Write(content)
	err = errors.Join(err, draft.Chmod(mode), draft.Close())
	if err != nil {
		return err
	}
	if os.Rename(draft.Name(), path) == nil {
		return nil
	}
	return os.WriteFile(path, content, mode)
}

// hosts is /etc/hosts, in the form the kubelet gives it.
func hosts(pod agentv1.ConfigPod, domain, address string, aliases []agentv1.ConfigHostAlias) []byte {
	var b bytes.Buffer
	b.WriteString("# Written by vxlet.\n" +
		"127.0.0.1\tlocalhost\n" +
		"::1\tlocalhost ip6-localhost ip6-loopback\n" +
		"fe00::0\tip6-localnet\n" +
		"fe00::0\tip6-mcastprefix\n" +
		"fe00::1\tip6-allnodes\n" +
		"fe00::2\tip6-allrouters\n")
	if address != "" && pod.Hostname != "" {
		names := pod.Hostname
		if pod.Subdomain != "" {
			names = fmt.Sprintf("%s.%s.%s.svc.%s\t%s", pod.Hostname, pod.Subdomain, pod.Namespace, domain, pod.Hostname)
		}
		fmt.Fprintf(&b, "%s\t%s\n", address, names)
	}
	for _, alias := range aliases {
		fmt.Fprintf(&b, "%s\t%s\n", alias.IP, strings.Join(alias.Hostnames, "\t"))
	}
	return b.Bytes()
}

// resolvConf is /etc/resolv.conf. With UseMachine it is the machine's own with what dns adds. What is
// there already is not added again, so the result is the same however often it is made.
func resolvConf(dns agentv1.ConfigDNS, machine []byte) []byte {
	var servers, search, options, other []string
	if dns.UseMachine {
		if len(dns.Nameservers)+len(dns.Search)+len(dns.Options) == 0 {
			return machine
		}
		for line := range strings.Lines(string(machine)) {
			line = strings.TrimSpace(line)
			words := strings.Fields(line)
			switch {
			case len(words) == 0:
			case words[0] == "nameserver" && len(words) > 1:
				servers = append(servers, words[1])
			case words[0] == "search", words[0] == "domain":
				search = words[1:]
			case words[0] == "options":
				options = append(options, words[1:]...)
			default:
				other = append(other, line)
			}
		}
	}
	add := func(to, more []string) []string {
		for _, one := range more {
			if !slices.Contains(to, one) {
				to = append(to, one)
			}
		}
		return to
	}
	// An option given again, such as ndots with another number, replaces the machine's.
	name := func(option string) string { before, _, _ := strings.Cut(option, ":"); return before }
	options = slices.DeleteFunc(options, func(old string) bool {
		return slices.ContainsFunc(dns.Options, func(given string) bool { return name(given) == name(old) })
	})
	servers, search, options = add(servers, dns.Nameservers), add(search, dns.Search), add(options, dns.Options)

	var b bytes.Buffer
	for _, line := range other {
		fmt.Fprintln(&b, line)
	}
	for _, server := range servers {
		fmt.Fprintln(&b, "nameserver", server)
	}
	if len(search) > 0 {
		fmt.Fprintln(&b, "search", strings.Join(search, " "))
	}
	if len(options) > 0 {
		fmt.Fprintln(&b, "options", strings.Join(options, " "))
	}
	return b.Bytes()
}

// machineID is the pod's UID in the form of /etc/machine-id: unique, and the same for the pod's whole
// life. A UID of another form gives a random one.
func machineID(uid string) string {
	id := strings.ToLower(strings.ReplaceAll(uid, "-", ""))
	if raw, err := hex.DecodeString(id); err != nil || len(raw) != 16 {
		return randomID()
	}
	return id
}

func randomID() string {
	raw := make([]byte, 16)
	_, _ = rand.Read(raw) // never fails: it ends the program instead
	return hex.EncodeToString(raw)
}

func (s *Server) path(name string) string { return filepath.Join(s.root, name) }

func (s *Server) writeMachineID(id string) error {
	err := put(s.path("/etc/machine-id"), []byte(id+"\n"), 0o644)
	// D-Bus reads its own, which is most often a link to the other.
	dbus := s.path("/var/lib/dbus/machine-id")
	if at, there := os.Lstat(dbus); there == nil && at.Mode().IsRegular() {
		err = errors.Join(err, put(dbus, []byte(id+"\n"), 0o644))
	}
	return err
}

// writeNames gives the machine the names of its pod. A file that the pod has a volume at is the pod's. The further
// containers have the names that they would have without it.
func (s *Server) writeNames(config *agentv1.Config, address string) error {
	var failed []error
	names := map[string][]byte{
		"hosts":    hosts(config.Pod, config.Cluster.Domain, address, config.HostAliases),
		"hostname": []byte(config.Pod.Hostname + "\n"),
	}
	if config.Pod.Hostname != "" {
		failed = append(failed, s.system.SetHostname(config.Pod.Hostname))
	}
	failed = append(failed, s.writeMachineID(machineID(config.Pod.UID)))

	for name, text := range names {
		if at := "/etc/" + name; (name != "hostname" || config.Pod.Hostname != "") && !slices.Contains(config.OwnFiles, at) {
			failed = append(failed, put(s.path(at), text, 0o644))
		}
	}
	text, _, err := s.keepResolver(config) // names.go
	names["resolv.conf"] = []byte(text)
	failed = append(failed, err)
	if len(config.Containers)+len(config.Ephemeral) > 0 {
		failed = append(failed, s.shareNames(names))
	}
	return errors.Join(failed...)
}

// mountVolumes makes the pod's emptyDir volumes and mounts what is in VolumesDir at its places. A volume that is
// there already stays as it is: an emptyDir lives as long as its pod, and a fork keeps what its source had in it. It
// stops at the first that cannot be made: made later, it would hide those inside it.
func (s *Server) mountVolumes(config *agentv1.Config) error {
	type step struct {
		at   string
		make func() error
	}
	var hidden, seen []step
	for i, dir := range config.EmptyDirs {
		// The place in the list names the backing directory.
		one := step{dir.Path, func() error { return s.makeEmptyDir(dir, s.path(fmt.Sprintf("%s/%d", backingDir, i))) }}
		if strings.HasPrefix(dir.Path, agentv1.VolumesDir+"/") {
			hidden = append(hidden, one)
		} else {
			seen = append(seen, one)
		}
	}
	for _, bind := range config.Binds {
		seen = append(seen, step{bind.Path, func() error { return s.bind(bind, config.Binds) }})
	}
	// A volume inside another one goes on top of it.
	slices.SortStableFunc(seen, func(a, b step) int { return strings.Compare(s.real(a.at), s.real(b.at)) })
	for _, one := range append(hidden, seen...) {
		if err := one.make(); err != nil {
			return fmt.Errorf("the volume at %s: %w", one.at, err)
		}
	}
	return nil
}

// real is a path without the link that /var/run is in most images.
func (s *Server) real(path string) string {
	rest, is := strings.CutPrefix(path, "/var/run/")
	if !is {
		return path
	}
	if to, err := os.Readlink(s.path("/var/run")); err != nil || filepath.Join("/var", to) != filepath.FromSlash("/run") && to != "/run" {
		return path
	}
	return "/run/" + rest
}

// behind is where to make what is to be mounted at a path. In a volume of files, which can only be read at its place,
// that is the volume itself, as the kubelet does it.
func (s *Server) behind(path string, binds []agentv1.ConfigBind) string {
	at, in := path, ""
	for _, bind := range binds {
		rest, is := strings.CutPrefix(s.real(path), s.real(bind.Path)+"/")
		if is && strings.HasPrefix(bind.From, agentv1.FilesDir+"/") && len(bind.Path) > len(in) {
			at, in = bind.From+"/"+rest, bind.Path
		}
	}
	return s.path(at)
}

// bind mounts a volume that is in VolumesDir or FilesDir, or a part of it, at its place.
func (s *Server) bind(bind agentv1.ConfigBind, all []agentv1.ConfigBind) error {
	at := s.path(bind.Path)
	over, err := s.initMounted(bind.Path)
	if err != nil || s.system.Mounted(at) && !over {
		return err
	}
	if bind.Disk && !s.system.Mounted(s.path(bind.From)) {
		return errors.New("its disk is not mounted")
	}
	from := s.path(bind.From)
	if _, err := os.Stat(from); errors.Is(err, fs.ErrNotExist) {
		if err := errors.Join(os.MkdirAll(from, 0o777), os.Chmod(from, 0o777)); err != nil {
			return err
		}
	}
	if bind.SubPath != "" {
		if from, err = s.system.SubPath(from, bind.SubPath, !bind.Image); err != nil {
			return err
		}
	}
	what, err := os.Stat(from)
	if err != nil {
		return err
	}
	if place := s.behind(bind.Path, all); what.IsDir() {
		err = os.MkdirAll(place, 0o755)
	} else if err = os.MkdirAll(filepath.Dir(place), 0o755); err == nil {
		var file *os.File
		if file, err = os.OpenFile(place, os.O_CREATE|os.O_RDONLY, 0o644); err == nil {
			err = file.Close()
		}
	}
	if err != nil {
		return err
	}
	if err := s.system.Bind(from, at, bind.ReadOnly); err != nil || !over {
		return err
	}
	return put(s.path(overFile(bind.Path)), []byte(s.system.BootID()), 0o644)
}

func (s *Server) makeEmptyDir(dir agentv1.ConfigEmptyDir, backing string) error {
	at := s.path(dir.Path)
	if err := os.MkdirAll(at, 0o777); err != nil {
		return err
	}
	over, err := s.initMounted(dir.Path)
	if err != nil || s.system.Mounted(at) && !over {
		return err
	}
	mount := func(backing string) error {
		err := s.system.MountEmpty(at, backing, dir.SizeBytes)
		if err == nil && over {
			err = put(s.path(overFile(dir.Path)), []byte(s.system.BootID()), 0o644)
		}
		return err
	}
	if dir.Memory {
		return mount("")
	}
	if _, err := os.Stat(backing + ".plain"); err == nil {
		return nil // it was empty when the pod began, so what is in it is the pod's
	}
	// What the image has at this path must not show in the volume, so an empty directory goes over it. A
	// path with nothing in it is used as it is: the main command may be in it already.
	_, err = os.Stat(backing)
	made := err == nil || over
	if has, err := os.ReadDir(at); err == nil && len(has) == 0 && !made {
		if err := os.Chmod(at, 0o777); err != nil {
			return err
		}
		return put(backing+".plain", nil, 0o600) // last: with it there, all of this is done
	}
	if err := errors.Join(os.MkdirAll(backing, 0o777), os.Chmod(backing, 0o777)); err != nil {
		return err
	}
	return mount(backing)
}

// overFile says that a volume is mounted over init's own mount at a path.
func overFile(path string) string {
	return RunDir + "/over" + strings.ReplaceAll(filepath.ToSlash(filepath.Clean(path)), "/", "-")
}

// initMounted says whether there is a mount of init's at a path, and none of the agent's on top of it. Init mounts
// memory at /tmp and /dev/shm, without the volume's size and, for a volume on the disk, not where it belongs. The one
// at /run stays: it is in memory and empty as well, and init and the agent have their own files there.
func (s *Server) initMounted(path string) (bool, error) {
	switch filepath.ToSlash(filepath.Clean(path)) {
	case "/tmp", "/dev/shm":
		return s.system.Mounted(s.path(path)) && !marked(s.root, overFile(path), s.system.BootID()), nil
	}
	return false, nil
}
