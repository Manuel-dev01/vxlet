package inside

import (
	"errors"
	"net/netip"
	"testing"
)

const heading = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"

func TestVisitors(t *testing.T) {
	const (
		listens = "   0: 00000000:0050 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 1\n"
		client  = "   1: 0700400A:0050 0800400A:9C40 01 00000000:00000000 00:00000000 00000000     0        0 2\n" // 10.64.0.8 to 10.64.0.7:80
		waits   = "   2: 0700400A:0050 0900400A:9C40 08 00000000:00000000 00:00000000 00000000     0        0 3\n"
		over    = "   3: 0700400A:0050 0800400A:9C41 06 00000000:00000000 00:00000000 00000000     0        0 4\n"
		probe   = "   4: 0700400A:0050 0700400A:9C42 01 00000000:00000000 00:00000000 00000000     0        0 5\n"
		tunnel  = "   5: 0100007F:0050 0100007F:9C43 01 00000000:00000000 00:00000000 00000000     0        0 6\n"
		goesOut = "   6: 0700400A:9C44 0800400A:1538 01 00000000:00000000 00:00000000 00000000     0        0 7\n"
		six     = "   0: 00000000000000000000000000000000:0050 00000000000000000000000000000000:0000 0A 0 0 0\n" +
			"   1: 0000000000000000FFFF00000700400A:0050 0000000000000000FFFF00000800400A:9C40 01 0 0 0\n"
	)
	for name, c := range map[string]struct {
		text string
		want int
	}{
		"nobody":           {heading + listens, 0},
		"its own":          {heading + listens + probe + tunnel + goesOut + over, 0},
		"two from outside": {heading + listens + client + waits, 2},
		"IPv6 sockets":     {heading + six, 1},
	} {
		sockets, err := readSockets(c.text)
		if got := visitors(sockets, netip.MustParseAddr("10.64.0.7")); err != nil || got != c.want {
			t.Errorf("%s: %d, %v; want %d", name, got, err, c.want)
		}
	}
	for _, text := range []string{"", "nothing of the kind", heading + "  1: 07", heading + "  1: xx:0050 0800400A:9C40 01"} {
		if _, err := readSockets(text); !errors.Is(err, ErrSockets) {
			t.Errorf("%q gives %v", text, err)
		}
	}
}
