#!/usr/bin/env python3
"""Checks the rules for connections from outside in a real kernel: a client, a pod that is the entry of a Service, and
two more pods that serve it, each with a network of its own.

A fourth network between them does as virtax does, and drops what has another source than its machine's address. It
also drops what the two other pods answer the client directly. All is gone when this ends. Needs root, python3 and nft:

    sudo unshare -n python3 test/netns/entry.py $(command -v nft) agent/nft/testdata
"""
import collections, json, socket, subprocess, sys, threading, time
nft, rules = sys.argv[1], sys.argv[2]
POD, OTHERS, CLIENT, OUT = "10.64.0.10", ("10.64.0.21", "10.64.0.22"), "192.0.2.7", "10.64.0.1"
sh = lambda c, **k: subprocess.run(c, shell=True, check=True, **k)
holders = []
def network():
    p = subprocess.Popen(["unshare", "-n", "sh", "-c", "echo; exec sleep 600"], stdout=subprocess.PIPE); p.stdout.readline()
    holders.append(p); return p.pid
def inside(pid, c): sh(f"nsenter -t {pid} -n sh -c '{c}'")
def apply(n): sh(f"{nft} -f {rules}/{n}.nft")

SERVE = r'''
import socket, sys, threading
def tcp(ip):
    s = socket.create_server((ip, 8080), backlog=512)
    while True:
        c, a = s.accept(); threading.Thread(target=one, args=(c, ip, a), daemon=True).start()
def one(c, ip, a):
    c.sendall(f"{ip} {a[0]}\n".encode())
    while (d := c.recv(99)): c.sendall(d)
    c.close()
def udp(ip):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind((ip, 5353))
    while True:
        d, a = s.recvfrom(99); s.sendto(f"{ip} {a[0]}".encode(), a)
for ip in sys.argv[1:]:
    for f in (tcp, udp): threading.Thread(target=f, args=(ip,), daemon=True).start()
print("up", flush=True); threading.Event().wait()
'''
CALL = r'''
import json, socket, sys, time
port, n = int(sys.argv[1]), int(sys.argv[2]); got, failed = [], []
for _ in range(n):
    try:
        with socket.create_connection(("10.64.0.10", port), timeout=3) as c: got.append(c.makefile().readline().split())
    except Exception as e: failed.append(type(e).__name__)
print(json.dumps([got, failed]))
'''
def serve(pid, *ips):
    p = subprocess.Popen(["nsenter", "-t", str(pid), "-n", sys.executable, "-c", SERVE, *ips], stdout=subprocess.PIPE)
    p.stdout.readline(); holders.append(p)
def python(pid, code, *args): return subprocess.Popen(["nsenter", "-t", str(pid), "-n", sys.executable, "-c", code, *map(str, args)], stdout=subprocess.PIPE, stdin=subprocess.PIPE, text=True)
def call(port, n=1): return json.loads(python(client, CALL, port, n).communicate()[0])
fail = 0
def check(name, ok, detail=""):
    global fail; fail += not ok; print("PASS" if ok else "FAIL", name, detail, flush=True)
try:
    me = subprocess.run("readlink /proc/self/ns/net", shell=True, capture_output=True, text=True).stdout
    middle, others, client = network(), network(), network()
    mine = subprocess.Popen(["sleep", "600"]); holders.append(mine)
    for name, pid, ips in (("pod", mine.pid, [POD]), ("others", others, OTHERS), ("client", client, [CLIENT])):
        sh(f"ip link add to-{name} type veth peer name eth0-{name}; ip link set to-{name} netns {middle}")
        if pid != mine.pid: sh(f"ip link set eth0-{name} netns {pid}")
        inside(pid, f"ip link set lo up; ip link set eth0-{name} name eth0; ip link set eth0 mtu 1450 up; " + "".join(f"ip addr add {ip}/32 dev eth0; " for ip in ips) +
               f"ip route add {OUT} dev eth0; ip route add default via {OUT} dev eth0")
        inside(middle, f"ip link set to-{name} up; ip addr add {OUT}/32 dev to-{name}; " + "".join(f"ip route add {ip} dev to-{name}; " for ip in ips))
    inside(middle, "echo 1 > /proc/sys/net/ipv4/ip_forward; echo 0 > /proc/sys/net/ipv4/conf/all/rp_filter; for i in /proc/sys/net/ipv4/conf/*/rp_filter; do echo 0 > $i; done")
    sh(f"nsenter -t {middle} -n {nft} -f -", input=f"""table ip virtax {{
      counter spoofed {{ }}
      counter direct {{ }}
      chain forward {{ type filter hook forward priority 0;
        iifname "to-pod" ip saddr != {POD} counter name spoofed drop
        iifname "to-others" ip daddr {CLIENT} counter name direct drop
      }}
    }}""".encode())
    # What the agent does when it starts (Linux.PassOn).
    sh("echo 1 > /proc/sys/net/ipv4/ip_forward; for i in /proc/sys/net/ipv4/conf/*/send_redirects; do echo 0 > $i; done")
    serve(mine.pid, POD); serve(others, *OTHERS)

    apply("swap-1")
    got, failed = call(62848)
    check("control: without an entry the port is refused", not got and failed == ["ConnectionRefusedError"], failed)
    apply("swap-1.to.outside-1")
    got, failed = call(62848, 600)
    n = collections.Counter(g[0] for g in got)
    check("spread over 3 endpoints", not failed and len(n) == 3 and min(n.values()) >= 130, dict(n))
    saw = {(g[0], g[1]) for g in got}
    check("the entry sees the client, the others see the entry", saw == {(POD, CLIENT), (OTHERS[0], POD), (OTHERS[1], POD)}, saw)
    with socket.create_connection((OTHERS[0], 8080), timeout=3) as c: check("from pod to pod nothing changes", c.recv(99).split()[1].decode() == POD)
    check("without endpoints TCP is refused", call(62850)[1] == ["ConnectionRefusedError"])

    # One socket for all, as a chatty client has. Its first packets find no endpoint.
    p = python(client, r'''
import socket, sys
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.settimeout(1); s.connect(("10.64.0.10", 62850))
for line in sys.stdin:
    s.send(b"x")
    try: print(s.recv(99).decode(), flush=True)
    except Exception as e: print(type(e).__name__, flush=True)
''')
    def udp(): p.stdin.write("\n"); p.stdin.flush(); return p.stdout.readline().strip()
    first = [udp(), udp()]
    apply("outside-1.to.outside-2"); then = udp()
    check("UDP: a client that was there before the endpoints gets them", first == ["TimeoutError"] * 2 and then == f"{OTHERS[0]} {POD}", (first, then))
    got, failed = call(62848, 200)
    check("after an update the endpoint that is gone gets nothing", not failed and {g[0] for g in got} == set(OTHERS), failed[:2])

    # A connection that is open stays with its endpoint while the endpoints change, and new ones do not fail.
    long = python(client, r'''
import socket, sys
c = socket.create_connection(("10.64.0.10", 62848), timeout=3); f = c.makefile("rw"); print(f.readline().strip(), flush=True)
for line in sys.stdin: f.write("still\n"); f.flush(); print(f.readline().strip(), flush=True)
'''); where = long.stdout.readline().split()
    calls = [python(client, CALL, 62848, 1500) for _ in range(3)]
    updates = 0
    while any(c.poll() is None for c in calls) and updates < 2000:
        apply("outside-2.to.outside-1"); apply("outside-1.to.outside-2"); updates += 2
        time.sleep(0.02)
    results = [json.loads(c.communicate()[0]) for c in calls]
    good, bad = sum(len(r[0]) for r in results), sum((r[1] for r in results), [])
    check("updates under load, no failed connection", good == 4500 and not bad and updates > 20, f"{good} connections, {updates} updates, {len(bad)} failed {bad[:2]}")
    long.stdin.write("\n"); long.stdin.flush()
    check("an open connection lives on", long.stdout.readline().strip() == "still", where)
    apply("outside-2.to.outside-1"); apply("outside-1.to.swap-1")
    check("without the entry it is refused again", call(62848)[1] == ["ConnectionRefusedError"])
    for name in ("spoofed", "direct"):
        text = subprocess.run(f"nsenter -t {middle} -n {nft} list counter ip virtax {name}", shell=True, capture_output=True, text=True).stdout
        check(f"nothing left with a wrong address: {name}", "packets 0 " in text, " ".join(text.split()))
finally:
    for p in holders: p.kill()
sys.exit(fail)
