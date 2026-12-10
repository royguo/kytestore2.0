#!/usr/bin/env python3
import json
import os
import platform

print(json.dumps({"role": os.environ["KYTE_LAB_ROLE"], "index": int(os.environ["KYTE_LAB_INDEX"]),
                  "kernel": platform.release(), "architecture": platform.machine(),
                  "cpus": len(os.sched_getaffinity(0)), "params": json.loads(os.environ["KYTE_LAB_PARAMS"])}))
