#!/usr/bin/env python3
"""Classify one live AF_SMC connection by its inode using Linux SOCK_DIAG."""
import ctypes
import errno
import json
import os
import signal
import socket
import struct
import subprocess
import time


def mode(fd):
    inode = os.fstat(fd).st_ino
    family = 43
    req = bytes([family, 0, 0, 16]) + bytes(48)
    header = struct.pack("=IHHII", 16 + len(req), 20, 0x301, 1, 0)
    with socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, 4) as net:
        net.settimeout(2)
        net.sendto(header + req, (0, 0))
        while True:
            data = net.recv(65536)
            while len(data) >= 16:
                size, kind = struct.unpack_from("=IH", data)
                if size < 16 or size > len(data):
                    raise ValueError("invalid diagnostic message length")
                msg, data = data[16:size], data[(size + 3) & ~3:]
                if kind == 3:
                    raise RuntimeError("live SMC socket missing from SOCK_DIAG")
                if kind == 2:
                    raise OSError(-struct.unpack_from("=i", msg)[0], "SMC SOCK_DIAG")
                if len(msg) < 64 or struct.unpack_from("=Q", msg, 56)[0] != inode:
                    continue
                result = {"mode": {0: "SMC-R", 1: "TCP fallback", 2: "SMC-D"}.get(msg[2], str(msg[2]))}
                attrs = msg[64:]
                while len(attrs) >= 4:
                    n, typ = struct.unpack_from("=HH", attrs)
                    if n < 4 or n > len(attrs):
                        break
                    if typ == 5 and n >= 12:
                        result["fallback_codes"] = [hex(x) for x in struct.unpack_from("=II", attrs, 4)]
                    attrs = attrs[(n + 3) & ~3:]
                return result


def probe(role, host, port):
    subprocess.run(["modprobe", "smc_diag"], capture_output=True)
    libc = ctypes.CDLL(None, use_errno=True)
    addr = struct.pack("=H", socket.AF_INET) + struct.pack("!H", port) + socket.inet_aton(host) + bytes(8)
    def call(fn, *args):
        rc = fn(*args)
        if rc < 0:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err))
        return rc
    if role == "server":
        with socket.socket(43, socket.SOCK_STREAM, 0) as sock:
            call(libc.bind, sock.fileno(), addr, len(addr))
            sock.listen(1)
            with socket.socket(fileno=call(libc.accept, sock.fileno(), None, None)) as peer:
                if peer.recv(1) != b"Q":
                    raise ValueError("SMC request mismatch")
                result = mode(peer.fileno())
                peer.sendall(b"R")
                peer.recv(1)
                return result
    for i in range(25):
        with socket.socket(43, socket.SOCK_STREAM, 0) as sock:
            try:
                call(libc.connect, sock.fileno(), addr, len(addr))
            except OSError as err:
                if err.errno != errno.ECONNREFUSED or i == 24:
                    raise
                time.sleep(.2)
                continue
            sock.sendall(b"Q")
            if sock.recv(1) != b"R":
                raise ValueError("SMC response mismatch")
            result = mode(sock.fileno())
            sock.sendall(b"A")
            return result


if __name__ == "__main__":
    def timed_out(*_):
        raise TimeoutError("SMC compatibility probe timed out")

    signal.signal(signal.SIGALRM, timed_out)
    signal.alarm(22)
    try:
        peer, = json.loads(os.environ["KYTE_LAB_HOSTS"])["server"]
        print(json.dumps(probe(os.environ["KYTE_LAB_ROLE"], peer, 19772)))
    except (OSError, RuntimeError, ValueError) as error:
        print(json.dumps({"unavailable": str(error)}))
