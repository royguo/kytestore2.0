"""Count guest CPU work using Linux perf_event_open. No guest compiler or perf package is needed."""
import ctypes
import fcntl
import json
import os
from pathlib import Path
import resource
import struct
import sys
import time


class Counters:
    # This dev profile uses x86-64 ECS. Count user-mode hardware events and all software task-clock time.
    def __init__(self, tids):
        self.fds = {}
        self.errors = {}
        libc = ctypes.CDLL(None, use_errno=True)
        for name, kind, config in (("cycles", 0, 0), ("instructions", 0, 1), ("task_clock_ns", 1, 1)):
            fds = []
            for tid in tids:
                flags = 1 | 2  # disabled, inherit into new worker threads and child processes
                if kind == 0:
                    flags |= 1 << 5 | 1 << 6  # exclude kernel and hypervisor
                attr = struct.pack("=IIQQQQQ", kind, 64, config, 0, 0, 3, flags).ljust(64, b"\0")
                fd = libc.syscall(298, attr, tid, -1, -1, 8)
                if fd < 0:
                    self.errors[name] = os.strerror(ctypes.get_errno())
                    break
                fds.append(fd)
            if len(fds) == len(tids):
                self.fds[name] = fds
                for fd in fds:
                    fcntl.ioctl(fd, 0x2400, 0)  # PERF_EVENT_IOC_ENABLE
            else:
                for fd in fds:
                    os.close(fd)

    def finish(self):
        counts, sampled = {}, {}
        for name, fds in self.fds.items():
            total = active = 0
            for fd in fds:
                fcntl.ioctl(fd, 0x2401, 0)
                raw = os.read(fd, 24)
                os.close(fd)
                if len(raw) != 24:
                    self.errors[name] = "counter unavailable"
                    continue
                value, enabled, running = struct.unpack("=QQQ", raw)
                if not running:
                    continue
                active += 1
                total += round(value * enabled / running)
            sampled[name] = [active, len(fds)]
            if not active:
                self.errors[name] = "counter did not run on any sampled thread"
            if name not in self.errors:
                counts[name] = total
        return {"counts": counts, "threads_counted_total": sampled, "unavailable": self.errors}


def children_cpu():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def process_cpu(pid):
    values = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(values[11]) + int(values[12])) / os.sysconf("SC_CLK_TCK")


def monitor(pid, directory):
    target = Path(directory)
    tids = [int(p.name) for p in Path(f"/proc/{pid}/task").iterdir()]
    events = Counters(tids)
    start_cpu, start = process_cpu(pid), time.monotonic()
    (target / "ready").touch()
    while not (target / "stop").exists() and time.monotonic() - start < 120:
        time.sleep(.04)
    data = dict(events.finish(), server_cpu_s=process_cpu(pid) - start_cpu,
                elapsed_s=time.monotonic() - start, threads=len(tids))
    temp = target / "result.tmp"
    temp.write_text(json.dumps(data))
    temp.replace(target / "result.json")


if __name__ == "__main__":
    monitor(int(sys.argv[1]), sys.argv[2])
