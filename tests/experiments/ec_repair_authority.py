#!/usr/bin/env python3
"""Return failure if production EC installation acknowledges bytes that differ from the independent stripe."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
from replica_faults import CHUNK, KIND, PAGE, aio, control, ec_shards, prepare_ec_sources


def trial(build, root, mixed):
    size = 6*PAGE+19
    wanted = 2
    shards = ec_shards(size)
    binary = build/"kytestore_chunkserver"
    source = aio.AioServer(root/"source", binary, 17)
    target = aio.AioServer(root/"target", binary, 18)
    try:
        source.start()
        inputs = [(s, shards[s]) for s in (0, 1, 3, 5, 7, 8)]
        if mixed:
            # A different legitimate input stripe has the same public geometry.
            # Send it through normal Append and Seal so all local CRCs are valid.
            original = shards[0]
            inputs[0] = (0, original[:2*PAGE] + aio.pattern(418, 0, PAGE) + original[3*PAGE:])
        options = prepare_ec_sources(source, target, size, wanted, inputs)
        for s, data in inputs:
            source.verify(100+s, data, size)
        target.start(extra=options)
        receipt = control(build/"kytestore_ut", target, CHUNK, KIND["install"])
        result = {"mixed_input": mixed, "bytes": size, "receipt": receipt,
                  "expected_sha256": hashlib.sha256(shards[wanted]).hexdigest()}
        if receipt["code"] == 0:
            aio.require(receipt["published"] and receipt["verified"] == size, "inconsistent install receipt")
            before = target.ok(3, CHUNK, 0, size)
            target.stop(crash=True)
            target.start(extra=options)
            after = target.ok(3, CHUNK, 0, size)
            aio.require(len(after) == size and after == before, "incomplete read or restart selected different bytes")
            differences = [i for i, (a, b) in enumerate(zip(after, shards[wanted])) if a != b]
            result.update(actual_sha256=hashlib.sha256(after).hexdigest(), different_bytes=len(differences),
                          difference_span=[differences[0], differences[-1]+1] if differences else [],
                          correct=not differences)
        else:
            target.stop(crash=True)
            target.start(extra=options)
            aio.require(target.call(7, CHUNK)[0] == 2, "rejected installation became visible")
        return result
    finally:
        for node in (source, target):
            node.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("build-dir", "data-dir", "output"):
        parser.add_argument("--"+key, type=Path, required=True)
    args = parser.parse_args()
    aio.IMAGE_ROOT = args.data_dir.resolve(strict=True)
    root = Path(tempfile.mkdtemp(prefix="ec-authority.", dir=aio.IMAGE_ROOT))
    report = {}
    for mixed, label in ((False, "control"), (True, "mixed")):
        directory = root/label
        directory.mkdir()
        report[label] = trial(args.build_dir.resolve(), directory, mixed)
    passed = report["control"].get("correct") and (report["mixed"]["receipt"]["code"] != 0 or report["mixed"].get("correct"))
    args.output.write_text(json.dumps({"passed": bool(passed), "artifacts": str(root), **report}, indent=2)+"\n")
    if passed:
        for node in aio.NODES:
            shutil.rmtree(node.image_directory)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
