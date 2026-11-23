# Layered IO metrics validation

- Debug + fault injection + Photon + SPDK, clean-profile run: **42/42**.
- Release + Photon + SPDK, fault injection OFF: **39/39**.
- Minimal Photon/SPDK OFF: **10/10**.
- Production source line coverage: **4804 / 5076 = 94.64%** (90% gate passed).
  Function 96.7%, branch 57.4%; no claim of 90% branch coverage.
- Real Prometheus receiver, query and pull tests enabled through
  `KYTESTORE_TEST_PROMETHEUS`; raw process output retained.
- Explicit per-fiber context and sample-off counters verified. Real SPDK DMA exhaustion
  and test-only 20 ms delays distinguish body receive, send, poll/IO completion, callback
  resumption and same-Chunk writer wait. Delay injection compiles out of production.
- Maximum supported escaped label budget with uint64 counters encodes OpenMetrics in
  **197019 bytes**, under the fixed 256 KiB cap. Both encoders and stale markers tested.
- Client/server module boundary check passed; no Curl/Protobuf/Snappy runtime dependency
  is introduced into the user Client library by layering the IO instrumentation.

`coverage-manifest.json` records the clean-profile coverage command and binary SHA.
`provenance.json`, `sources.sha256`, result CSV and selected logs provide final evidence.
Performance results are separately under `tests/benchmarks/results/2026-11-17-io-layers/`.
