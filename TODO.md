# Project TODO

## Performance optimization

- [ ] Optimize metadata performance.

### EC_UAW mini-cluster

- [ ] Compare 16, 24 and 32 application lanes per client on the fixed topology. Track logical GiB/s, P99 latency and NVMe queue depth.
- [ ] Measure the effect of placing the ChunkServer RTC owner on a core with less network interrupt work. Keep the workload and disk placement fixed.
- [ ] At peak throughput, vary SDK I/O threads and ChunkServer memory separately. Compare CPU-seconds per GiB and peak RSS at equivalent throughput, latency and data integrity.

## Architecture upgrades

## Operations improvements

- [ ] Automate cluster performance testing on cloud infrastructure.

## Ecosystem integrations

- [ ] Integrate KyteStore with the RocksDB ecosystem.
- [ ] Add support for distributed cache plugins.
- [ ] Add support for distributed filesystem plugins.
