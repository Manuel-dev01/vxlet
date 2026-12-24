package guest

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Path is where commands are looked for when nothing else is said.
const Path = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

// User is whom a container's command runs as.
type User struct {
	UID, GID int
	Home     string
	Groups   []int
}

// FindUser reads "uid", "uid:gid" or names, by the texts of the container's /etc/passwd and /etc/group. A number is
// never taken for a name. Groups are those given, and those that /etc/group has the user in.
func FindUser(passwd, group, user string, groups []int64) (User, error) {
	who, as, hasGroup := strings.Cut(user, ":")
	found := User{Home: "/"}
	name := ""
	if who == "" {
		who = "0"
	}
	uid, err := strconv.ParseUint(who, 10, 31)
	numeric := err == nil
	known := false
	for line := range strings.Lines(passwd) {
		// name:password:uid:gid:comment:home:shell
		words := strings.Split(strings.TrimSpace(line), ":")
		if len(words) < 6 || numeric && words[2] != strconv.FormatUint(uid, 10) || !numeric && words[0] != who {
			continue
		}
		id, err1 := strconv.ParseUint(words[2], 10, 31)
		gid, err2 := strconv.ParseUint(words[3], 10, 31)
		if err1 != nil || err2 != nil {
			continue
		}
		known, name = true, words[0]
		found.UID, found.GID = int(id), int(gid)
		if words[5] != "" {
			found.Home = words[5]
		}
		break
	}
	if !known {
		if !numeric {
			return User{}, fmt.Errorf("its image has no user %q", who)
		}
		found.UID = int(uid)
	}

	given, err := strconv.ParseUint(as, 10, 31)
	if hasGroup && err == nil {
		found.GID = int(given)
	}
	isGroup := !hasGroup || err == nil
	for line := range strings.Lines(group) {
		// name:password:gid:members
		words := strings.Split(strings.TrimSpace(line), ":")
		if len(words) < 3 {
			continue
		}
		gid, err := strconv.ParseUint(words[2], 10, 31)
		if err != nil {
			continue
		}
		if !isGroup && words[0] == as {
			found.GID, isGroup = int(gid), true
		}
		if len(words) > 3 && name != "" && slices.Contains(strings.Split(words[3], ","), name) {
			found.Groups = append(found.Groups, int(gid))
		}
	}
	if !isGroup {
		return User{}, fmt.Errorf("its image has no group %q", as)
	}
	// Its own group is one of them too: some programs look for it there alone.
	all := append([]int{found.GID}, found.Groups...)
	for _, one := range groups {
		all = append(all, int(one))
	}
	slices.Sort(all)
	found.Groups = slices.Compact(all)
	return found, nil
}

// capabilityNames are the kernel's, by their numbers.
var capabilityNames = []string{
	"CHOWN", "DAC_OVERRIDE", "DAC_READ_SEARCH", "FOWNER", "FSETID", "KILL", "SETGID", "SETUID", "SETPCAP",
	"LINUX_IMMUTABLE", "NET_BIND_SERVICE", "NET_BROADCAST", "NET_ADMIN", "NET_RAW", "IPC_LOCK", "IPC_OWNER",
	"SYS_MODULE", "SYS_RAWIO", "SYS_CHROOT", "SYS_PTRACE", "SYS_PACCT", "SYS_ADMIN", "SYS_BOOT", "SYS_NICE",
	"SYS_RESOURCE", "SYS_TIME", "SYS_TTY_CONFIG", "MKNOD", "LEASE", "AUDIT_WRITE", "AUDIT_CONTROL", "SETFCAP",
	"MAC_OVERRIDE", "MAC_ADMIN", "SYSLOG", "WAKE_ALARM", "BLOCK_SUSPEND", "AUDIT_READ", "PERFMON", "BPF",
	"CHECKPOINT_RESTORE",
}

// Capabilities gives the ones that are left, as a bit for each: all without those dropped, and with those kept.
func Capabilities(drop, keep []string) (left uint64, err error) {
	bits := func(names []string) (of uint64, err error) {
		for _, name := range names {
			name = strings.TrimPrefix(strings.ToUpper(name), "CAP_")
			if name == "ALL" {
				return ^uint64(0), nil
			}
			n := slices.Index(capabilityNames, name)
			if n < 0 {
				return 0, fmt.Errorf("the capability %q is none", name)
			}
			of |= 1 << n
		}
		return of, nil
	}
	dropped, err := bits(drop)
	if err != nil {
		return 0, err
	}
	kept, err := bits(keep)
	return ^dropped | kept, err
}
