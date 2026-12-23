package chaos

import (
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"
)

const (
	// seedVariable has a run of TestRandomKills done again. What is done is then the same. When it happens to
	// vxlet is not, so a fault that showed once may take some runs to show again.
	seedVariable = "VXLET_CHAOS_SEED"
	kills        = 10
)

// The controller is killed at any moment, while pods come and go.
func TestRandomKills(t *testing.T) {
	seed := uint64(time.Now().UnixNano())
	if text := os.Getenv(seedVariable); text != "" {
		var err error
		if seed, err = strconv.ParseUint(text, 10, 64); err != nil {
			t.Fatalf("%s: %v", seedVariable, err)
		}
	}
	t.Logf("%s=%d", seedVariable, seed)
	random := rand.New(rand.NewPCG(seed, 0))
	w := newWorld(t)
	w.fake.Latency("Machine.Create", 50*time.Millisecond)
	w.fake.Latency("Disk.Copy", 20*time.Millisecond)

	w.service("api")
	w.deploy("api", 1)
	w.deploy("web", 0)
	pods, made := []string{}, 0
	act := func() string {
		switch pick := random.IntN(10); {
		case pick < 4:
			n := random.Int32N(9)
			w.scale("api", n)
			return fmt.Sprint("scale api to ", n)
		case pick < 6:
			n := random.Int32N(4)
			w.scale("web", n)
			return fmt.Sprint("scale web to ", n)
		case pick < 7:
			w.endpoint("api", fmt.Sprintf("10.44.1.%d", random.IntN(250)+1))
			return "another endpoint"
		case pick < 9 || len(pods) == 0:
			made++
			name := fmt.Sprint("one-", made)
			w.pod(name)
			pods = append(pods, name)
			return "make " + name
		default:
			i := random.IntN(len(pods))
			name := pods[i]
			w.remove(name)
			pods = append(pods[:i], pods[i+1:]...)
			return "delete " + name
		}
	}
	for kill := range kills {
		vxlet := w.begin("")
		var did []string
		for range 1 + random.IntN(3) {
			time.Sleep(time.Duration(random.IntN(1500)) * time.Millisecond)
			did = append(did, act())
		}
		time.Sleep(time.Duration(random.IntN(1000)) * time.Millisecond)
		if !vxlet.runs() {
			t.Fatalf("vxlet ended by itself: %v", vxlet.cmd.ProcessState)
		}
		vxlet.kill()
		if random.IntN(3) == 0 {
			did = append(did, "with no vxlet: "+act())
		}
		t.Logf("kill %d, after: %q", kill+1, did)
	}
	w.start()
	w.converges()

	// And it all goes when nobody wants it any more.
	w.scale("api", 0)
	w.scale("web", 0)
	for _, name := range pods {
		w.remove(name)
	}
	w.converges()
	if left := w.machines(); len(left) != 0 {
		t.Errorf("no pod is left, and %d machines are", len(left))
	}
}
