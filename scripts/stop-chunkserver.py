#!/usr/bin/env python3
"""Stop one Linux ChunkServer by PID. A forced stop exits with EX_TEMPFAIL (75)."""
import argparse
import os
import select
import signal
import sys
import time


def stop(pid, grace_ms):
    fd = os.pidfd_open(pid)
    try:
        exited = select.poll()
        exited.register(fd, select.POLLIN)
        start = time.monotonic()
        forced = False
        try:
            signal.pidfd_send_signal(fd, signal.SIGTERM)
            if not exited.poll(grace_ms):
                signal.pidfd_send_signal(fd, signal.SIGKILL)
                forced = True
        except ProcessLookupError:
            pass  # The process exited between polling and signal delivery.
        if not exited.poll(2000):
            print(f"chunkserver_stop pid={pid} result=exit_unconfirmed", file=sys.stderr)
            return 1
        elapsed_ms = round((time.monotonic() - start) * 1000)
        result = "killed" if forced else "exited"
        print(f"chunkserver_stop pid={pid} result={result} elapsed_ms={elapsed_ms}", flush=True)
        return os.EX_TEMPFAIL if forced else 0
    finally:
        os.close(fd)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pid", type=int, help="PID of the running ChunkServer")
    parser.add_argument("--grace-ms", type=int, default=2000, help="time to drain after SIGTERM (default 2000)")
    args = parser.parse_args()
    if args.pid <= 1 or not 0 <= args.grace_ms <= 2147483647:
        parser.error("expected a process PID > 1 and a nonnegative poll timeout in milliseconds")
    try:
        sys.exit(stop(args.pid, args.grace_ms))
    except OSError as error:
        sys.exit(f"chunkserver_stop pid={args.pid} error={error}")
