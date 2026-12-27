package guest

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"

	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

// Virtax's init gives a machine its own host name and an /etc/resolv.conf with its own name server each time that it is
// told what the machine is to be, such as after a live move, and says nothing of it to the agent. So the agent keeps
// both itself: see KeepNames.
//
// The host name is always the pod's. In Kubernetes a container cannot change it either, unless it is privileged.
//
// /etc/resolv.conf is the pod's to change. In Kubernetes the kubelet writes it once, a container can then write into it,
// and that stays; it cannot replace the file, which is a mount. So only what is init's is put right: see byInit. A
// change of the pod's own is put back too when init has written over it.

const (
	resolvConfFile = "/etc/resolv.conf"
	hostnameFile   = "/proc/sys/kernel/hostname"
	// resolverFile is what the agent knows of /etc/resolv.conf, for the next agent of this boot.
	resolverFile = RunDir + "/resolver.json"
)

// resolver is what is known of /etc/resolv.conf.
type resolver struct {
	Boot string `json:"boot"`
	Pod  string `json:"pod"` // the pod's UID
	// Machine is the file as init wrote it last.
	Machine string `json:"machine"`
	// Own is the file as the pod itself changed it, once it has Changed it.
	Own     string `json:"own,omitempty"`
	Changed bool   `json:"changed,omitempty"`
	// file is the one that was there at the last look. The next agent does not know it.
	file os.FileInfo
}

// wants is what is to be in the file.
func (r *resolver) wants(dns agentv1.ConfigDNS) string {
	if r.Changed {
		return r.Own
	}
	return string(resolvConf(dns, []byte(r.Machine)))
}

// byInit says whether what is in the file now came from init: nothing but name servers, in another file than before,
// since init replaces it. A process of the pod that writes just name servers writes them into the file that is there,
// as it would have to in Kubernetes. What init wrote before is init's however it got there.
func (r *resolver) byInit(text string, now os.FileInfo) bool {
	return onlyServers(text) && (text == r.Machine || r.file != nil && !os.SameFile(r.file, now))
}

func onlyServers(text string) bool {
	servers := 0
	for line := range strings.Lines(text) {
		if words := strings.Fields(line); len(words) != 2 || words[0] != "nameserver" {
			return false
		}
		servers++
	}
	return servers > 0
}

// keepResolver sees to /etc/resolv.conf, and says whether it had to be written. text is what the pod is to have there.
func (s *Server) keepResolver(config *agentv1.Config) (text string, wrote bool, err error) {
	path := s.path(resolvConfFile)
	is, info, err := look(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return string(resolvConf(config.DNS, nil)), false, err
	}
	missing := err != nil
	was := s.resolverOf(config.Pod.UID)
	known := was
	switch {
	case slices.Contains(config.OwnFiles, resolvConfFile):
		return string(resolvConf(config.DNS, []byte(is))), false, nil
	case known.Boot == "":
		// The first look of this boot, or at a fork. Init has written the file, or it is the source's.
		known = resolver{Boot: s.system.BootID(), Pod: config.Pod.UID, Machine: known.Machine, file: info}
		if known.Machine == "" || onlyServers(is) {
			known.Machine = is
		}
	case missing, is == known.wants(config.DNS):
	case known.byInit(is, info):
		known.Machine = is
	default:
		known.Own, known.Changed = is, true
	}
	text = known.wants(config.DNS)
	if is != text {
		if err := put(path, []byte(text), 0o644); err != nil {
			return text, false, err
		}
		wrote = true
		if _, info, err = look(path); err != nil {
			return text, wrote, err
		}
	}
	known.file = info
	s.resolver = known
	if was.file = info; known != was { // what the next agent is to know of it is something else now
		kept, err := json.Marshal(known)
		if err == nil {
			err = put(s.path(resolverFile), kept, 0o600)
		}
		if err != nil {
			s.warn("what is known of /etc/resolv.conf could not be kept", err)
		}
	}
	return text, wrote, nil
}

// look reads a file, and says which one it was.
func look(path string) (text string, which os.FileInfo, err error) {
	file, err := os.Open(path)
	if err != nil {
		return "", nil, err
	}
	defer file.Close()
	if which, err = file.Stat(); err != nil {
		return "", nil, err
	}
	all, err := io.ReadAll(file)
	return string(all), which, err
}

// resolverOf is what is known of the file for a pod in this boot. For another pod, whose memory a fork came from, that
// is only what init wrote.
func (s *Server) resolverOf(uid string) resolver {
	known, boot := s.resolver, s.system.BootID()
	if known.Boot == "" {
		if text, err := os.ReadFile(s.path(resolverFile)); err != nil || json.Unmarshal(text, &known) != nil {
			return resolver{}
		}
	}
	switch {
	case known.Boot != boot:
		return resolver{}
	case known.Pod != uid:
		return resolver{Machine: known.Machine}
	}
	return known
}

// keepNames puts right what init has written over, and says whether that is done: a fork gets its names only with its
// identity.
func (s *Server) keepNames() (done bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.config == nil {
		return true // they are written with the configuration
	}
	if !s.identity.Reidentified {
		return false
	}
	if want := s.config.Pod.Hostname; want != "" {
		now, err := os.ReadFile(s.path(hostnameFile))
		if is := strings.TrimSpace(string(now)); err == nil && is != want {
			if err = s.system.SetHostname(want); err == nil {
				s.log.Info("the host name was changed, and is the pod's again", "was", is)
			}
		}
		if err != nil {
			s.warn("the host name could not be kept", err)
		}
	}
	text, wrote, err := s.keepResolver(s.config)
	if wrote {
		s.log.Info("/etc/resolv.conf was written over, and is the pod's again")
	}
	if err == nil && s.config.DNS.UseMachine && len(s.config.Containers)+len(s.config.Ephemeral) > 0 {
		err = s.shareNames(map[string][]byte{"resolv.conf": []byte(text)}) // the machine's can be another one now
	}
	if err != nil {
		s.warn("/etc/resolv.conf could not be kept", err)
	}
	return true
}
