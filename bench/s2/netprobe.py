"""Run inside a machine by the old-address check, with `python -c`. Standard library only.

  listen PORT          accept connections and read what they send
  talk ADDRESS PORT    hold one connection open and send a byte on it five times a second
  sniff ADDRESS SECS   count the packets that arrive from ADDRESS
  sockets ADDRESS      count the TCP sockets here that are bound to ADDRESS
"""

import json
import socket
import struct
import sys
import threading
import time


def listen(port):
    server = socket.create_server(("0.0.0.0", int(port)), backlog=16)

    def drain(connection):
        with connection:
            while connection.recv(4096):
                pass

    while True:
        threading.Thread(target=drain, args=(server.accept()[0],), daemon=True).start()


def talk(address, port):
    # Never connects again: a new connection would come from the new address and prove nothing.
    with socket.create_connection((address, int(port)), timeout=10) as s:
        s.settimeout(None)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        while True:
            s.sendall(b".")
            time.sleep(0.2)


def sniff(address, seconds):
    want = socket.inet_aton(address)
    every_protocol = socket.htons(0x0003)
    count = 0
    with socket.socket(socket.AF_PACKET, socket.SOCK_DGRAM, every_protocol) as s:
        end = time.monotonic() + float(seconds)
        while (left := end - time.monotonic()) > 0:
            s.settimeout(left)
            try:
                data, (_, protocol, kind, *_) = s.recvfrom(65535)
            except TimeoutError:
                break
            if kind == socket.PACKET_OUTGOING:
                continue
            sender = {0x0800: data[12:16], 0x0806: data[14:18]}.get(protocol)  # IPv4, ARP
            count += sender == want
    print(json.dumps({"packets": count}))


def sockets(address):
    # /proc/net/tcp writes an address as the hex of its four bytes read as a little-endian number.
    want = "%08X" % struct.unpack("<I", socket.inet_aton(address))
    with open("/proc/net/tcp") as table:
        rows = [line.split() for line in table][1:]
    print(json.dumps({"sockets": sum(row[1].split(":")[0] == want for row in rows)}))


{"listen": listen, "talk": talk, "sniff": sniff, "sockets": sockets}[sys.argv[1]](*sys.argv[2:])
