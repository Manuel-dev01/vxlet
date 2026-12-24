package guest

import (
	"reflect"
	"testing"
)

func TestFindUser(t *testing.T) {
	const passwd = "root:x:0:0:root:/root:/bin/sh\nbroken\nweb:x:33:34:web:/srv:/bin/sh\n70:x:71:71::/odd:/bin/sh\nbare:x:80:80:::\n"
	const group = "root:x:0:\nweb:x:34:\ndisk:x:6:root,web\nmail:x:8:webmaster\nadm:x:4:web\n"
	for _, c := range []struct {
		user   string
		groups []int64
		want   User
		fails  bool
	}{
		{"", nil, User{0, 0, "/root", []int{0, 6}}, false},
		{"0", []int64{5, 5, 0}, User{0, 0, "/root", []int{0, 5, 6}}, false},
		{"web", nil, User{33, 34, "/srv", []int{4, 6, 34}}, false},
		{"33", nil, User{33, 34, "/srv", []int{4, 6, 34}}, false},
		{"33:0", nil, User{33, 0, "/srv", []int{0, 4, 6}}, false},
		{"web:disk", nil, User{33, 6, "/srv", []int{4, 6}}, false},
		{"70", nil, User{70, 0, "/", []int{0}}, false}, // a number is never a name
		{"1000", []int64{2000}, User{1000, 0, "/", []int{0, 2000}}, false},
		{"1000:1000", nil, User{1000, 1000, "/", []int{1000}}, false},
		{"bare", nil, User{80, 80, "/", []int{80}}, false},
		{"nobody", nil, User{}, true},
		{"web:none", nil, User{}, true},
	} {
		got, err := FindUser(passwd, group, c.user, c.groups)
		if (err != nil) != c.fails || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%q: got %+v, %v, want %+v", c.user, got, err, c.want)
		}
	}
	if got, err := FindUser("", "", "", nil); err != nil || !reflect.DeepEqual(got, User{0, 0, "/", []int{0}}) {
		t.Errorf("without the files: %+v, %v", got, err)
	}
}

func TestCapabilities(t *testing.T) {
	const all = ^uint64(0)
	for _, c := range []struct {
		drop, keep []string
		want       uint64
		fails      bool
	}{
		{nil, nil, all, false},
		{[]string{"NET_RAW"}, nil, all &^ (1 << 13), false},
		{[]string{"ALL"}, nil, 0, false},
		{[]string{"all"}, []string{"NET_BIND_SERVICE", "CAP_CHOWN"}, 1<<10 | 1, false},
		{[]string{"NET_RAW", "KILL"}, []string{"KILL"}, all &^ (1 << 13), false},
		{[]string{"ALL"}, []string{"CHECKPOINT_RESTORE"}, 1 << 40, false},
		{[]string{"NET_RAWR"}, nil, 0, true},
	} {
		got, err := Capabilities(c.drop, c.keep)
		if (err != nil) != c.fails || !c.fails && got != c.want {
			t.Errorf("drop %q, keep %q: got %x, %v, want %x", c.drop, c.keep, got, err, c.want)
		}
	}
}
