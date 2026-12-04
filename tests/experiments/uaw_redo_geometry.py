"""Estimate UAW redo traffic for the current layout and the deferred MIX proposal."""
import argparse
import csv
import sys


def model(append_bytes, total_bytes, *, stripe, packet, parity, trailer, allow_mix, baseline_window=False):
    tail = window = written = mixes = 0
    limit = 2 * packet + trailer
    if not baseline_window:
        target = stripe + ((stripe + 4095) // 4096) * trailer
        limit = min(target, limit + (2 << 20) // parity)
    for offset in range(0, total_bytes, append_bytes):
        remaining = min(append_bytes, total_bytes - offset)
        while remaining:
            size = min(remaining, stripe - tail)
            end = tail + size
            remaining -= size
            if end == stripe:
                tail = window = 0
                continue
            first, last = tail // packet, (end - 1) // packet
            snapshot = min(end, packet)
            if first == last and (tail == 0 or window + size + trailer <= limit):
                body = size
            else:
                left = packet - tail % packet
                mixed = max(left, size - left)
                if allow_mix and last == first + 1 and mixed < snapshot and window + mixed + trailer <= limit:
                    body = mixed
                    mixes += 1
                else:
                    body = snapshot
                    window = 0
            written += parity * (body + trailer)
            window += body + trailer
            tail = end
    return written, mixes


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-window", action="store_true", help="reproduce the historical two-fragment model")
    args = parser.parse_args()
    writer = csv.writer(sys.stdout)
    writer.writerow(("append_kib", "current_redo_bytes", "modeled_redo_bytes", "mix_records_per_unit", "saved_pct"))
    # 21 MiB covers complete cycles of the tested sizes and stripes within one group. KUR1 has a 119-byte trailer.
    geometry = dict(stripe=512 << 10, packet=64 << 10, parity=3, trailer=119, baseline_window=args.baseline_window)
    for kib in (3, 4, 7, 16, 64, 512):
        current, _ = model(kib << 10, 21 << 20, allow_mix=False, **geometry)
        candidate, records = model(kib << 10, 21 << 20, allow_mix=True, **geometry)
        writer.writerow((kib, current, candidate, records, round(100 * (1 - candidate / current), 2) if current else 0))
