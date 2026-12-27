#!/usr/bin/env python3
"""Checks the rendered Service rules in a real kernel, not only their text.

Applies the golden rulesets and updates of agent/nft/testdata in a network namespace of its own and opens
connections through them. Changes nothing outside the namespace. Needs root, python3 and nft:

    sudo unshare -n python3 test/netns/service_table.py $(command -v nft) agent/nft/testdata
"""
import collections, os, re, socket, subprocess, sys, threading, time
nft, rules = sys.argv[1], sys.argv[2]
sh = lambda c: subprocess.run(c, shell=True, check=True)
sh("ip link set lo up; for a in 10 21 22; do ip addr add 10.64.0.$a/32 dev lo; done; ip link add d0 type dummy; ip link set d0 up; ip route add default dev d0 src 10.64.0.10")
def apply(n): sh(f"{nft} -f {rules}/{n}.nft")
def serve(ip):
    s = socket.create_server((ip, 8080), backlog=512)
    def loop():
        while True:
            c, _ = s.accept(); c.sendall(ip.encode()); c.close()
    threading.Thread(target=loop, daemon=True).start()
for ip in ("10.64.0.10", "10.64.0.21", "10.64.0.22"): serve(ip)
u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); u.bind(("10.64.0.21", 5353))
def echo():
    while True:
        d, a = u.recvfrom(100); u.sendto(d, a)
threading.Thread(target=echo, daemon=True).start()
def get(ip, port=80):
    with socket.create_connection((ip, port), timeout=3) as c: return c.recv(99).decode()
fail = 0
def check(name, ok, detail=""):
    global fail; fail += not ok; print("PASS" if ok else "FAIL", name, detail)
for n in ("empty", "cluster", "no-endpoints", "swap-1"): apply(n)
check("all golden files load", True)
n = collections.Counter(get("10.43.0.50") for _ in range(400)); check("spread over 2 endpoints", len(n) == 2 and min(n.values()) >= 120, dict(n))
check("hairpin", get("10.43.0.52") == "10.64.0.10")
check("direct traffic untouched", get("10.64.0.21", 8080) == "10.64.0.21")
def refused(kind, ip, port=80):
    s = socket.socket(socket.AF_INET, kind); s.settimeout(2); t = time.time()
    try:
        s.connect((ip, port))
        if kind == socket.SOCK_DGRAM: s.send(b"x"); s.recv(9)
        return False, "answered"
    except (ConnectionRefusedError, PermissionError): return True, f"{(time.time()-t)*1000:.1f} ms"
    except Exception as e: return False, repr(e)
check("no endpoints: TCP refused", *refused(socket.SOCK_STREAM, "10.43.0.53"))
# The kernel fails a rejected local UDP send at once with EPERM; it does not come back as the
# ECONNREFUSED that an ICMP answer from another host would give. Either way nothing waits.
check("no endpoints: UDP fails at once", *refused(socket.SOCK_DGRAM, "10.43.0.53"))
check("unknown cluster IP refused", *refused(socket.SOCK_STREAM, "10.43.200.1"))
c = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); c.settimeout(2); c.connect(("10.43.0.51", 53)); c.send(b"hi")
check("UDP service answers", c.recv(9) == b"hi")
# Every update ends in the ruleset that a fresh start with the new table gives. nft lists chains in
# the order they were made, so the listings are compared chain by chain.
def listing():
    text = subprocess.run([nft, "list", "table", "ip", "vxlet"], check=True, capture_output=True, text=True).stdout
    blocks = re.findall(r"^\t(?:chain|map) .*?^\t}", text, re.M | re.S)
    # A map's elements are listed in no fixed order, and over several lines.
    return sorted(normal(b) for b in blocks)
def normal(block):
    if not block.startswith("\tmap"): return block
    head, _, rest = block.partition("elements = {")
    return head.split("{")[0] + "|".join(sorted(" ".join(e.split()) for e in rest.replace("}", "").split(",") if e.strip()))
updates = sorted(f[:-4] for f in os.listdir(rules) if ".to." in f)
for update in updates:
    old, new = update.split(".to.")
    apply(new); want = listing(); apply(old); before = listing(); apply(update)
    check(f"update {update}", listing() == want and before != want)
apply("swap-1")
errors, done, seen = [], False, 0
def load():
    global seen
    while not done:
        try: get("10.43.0.50"); seen += 1
        except Exception as e: errors.append(repr(e))
ts = [threading.Thread(target=load) for _ in range(4)]; [t.start() for t in ts]
for i in range(150): apply("swap-1.to.swap-2" if i % 2 == 0 else "swap-2.to.swap-1")
apply("swap-1.to.swap-2"); done = True; [t.join() for t in ts]
check("150 updates under load, no failed connect", not errors and seen > 100, f"{seen} connects, {len(errors)} errors {errors[:2]}")
check("after the swap the removed endpoint gets nothing", {get("10.43.0.50") for _ in range(100)} == {"10.64.0.22"})
apply("sticky"); first = get("10.43.0.50")
check("affinity: one endpoint for all connections", {get("10.43.0.50") for _ in range(100)} == {first})
firsts = collections.Counter()
for _ in range(40): apply("sticky"); firsts[get("10.43.0.50")] += 1
check("affinity: the first choice is still spread", len(firsts) == 2, dict(firsts))
apply("sticky-2"); check("affinity: with one endpoint", get("10.43.0.50") == "10.64.0.22")
apply("sticky-2.to.sticky"); check("affinity: kept when an endpoint is added", {get("10.43.0.50") for _ in range(100)} == {"10.64.0.22"})
apply("sticky"); [apply("sticky") for _ in iter(lambda: get("10.43.0.50") == "10.64.0.21", True)]
apply("sticky.to.sticky-2"); check("affinity: another endpoint once its own is gone", get("10.43.0.50") == "10.64.0.22")
apply("sticky-1s"); seen = set()
for _ in range(12): seen.add(get("10.43.0.50")); time.sleep(1.3)
check("affinity: ends after its time", len(seen) == 2, seen)
apply("sticky-1s.to.swap-1"); check("affinity: off again", len({get("10.43.0.50") for _ in range(100)}) == 2)
# The node's address is another machine's. Here it is one that nothing listens on.
sh("ip addr add 10.64.255.250/32 dev lo")
check("control: without node ports the node refuses", *refused(socket.SOCK_STREAM, "10.64.255.250", 30080))
apply("node-1"); n = collections.Counter(get("10.64.255.250", 30080) for _ in range(400))
check("node port: spread over 3 endpoints", len(n) == 3 and min(n.values()) >= 70, dict(n))
check("node port: the cluster IP goes on", len({get("10.43.0.50") for _ in range(100)}) == 3)
c = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); c.settimeout(2); c.connect(("10.64.255.250", 30080)); c.send(b"hi")
check("node port: UDP with the same number", c.recv(9) == b"hi")
check("node port: without endpoints refused", *refused(socket.SOCK_STREAM, "10.64.255.250", 30082))
apply("node-1.to.node-2"); check("node port: follows an update", {get("10.64.255.250", 30080) for _ in range(50)} == {"10.64.0.22"})
apply("node-2.to.swap-2"); check("node port: refused once it is gone", *refused(socket.SOCK_STREAM, "10.64.255.250", 30080))
subprocess.run(f"{nft} delete table ip vxlet", shell=True)
r = socket.socket(); r.settimeout(1)
try: r.connect(("10.43.0.50", 80)); ok = False
except Exception as e: ok = True
check("control: without the table the ClusterIP does not work", ok)
sys.exit(fail)
