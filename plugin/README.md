# SDK plugins

SDK plugins adapt application storage interfaces to KyteStore's public Blob API. Each plugin owns its dependencies and builds against `KyteStore::sdk`. The Blob SDK can also be used directly.

| Plugin name | Integration |
| --- | --- |
| [`rocksdb`](rocksdb/README.md) | Independently built RocksDB distribution for one Primary and multiple Secondary instances |
| [`kitecache`](kitecache/README.md) | [KiteCache Plugin](../docs/guides/plugin-kitecache.md) with namespace isolation, per-bucket eviction, shard leases and transparent KV forwarding |
| [`object`](object/README.md) | Reserved in-process object SDK for applications that address data by key |

## Build one plugin

After building the SDK with `./build.sh`, use `./build.sh --list-plugins` to list available drivers. A reserved directory without an executable driver is excluded. Each command below builds only the selected plugin.

```sh
./build.sh --plugin rocksdb
./build.sh --plugin kitecache
```

The launcher prefers `output/release/sdk/` and uses `output/debug/sdk/` when only debug is available. Select a profile with `--release` or `--debug`, or supply `--sdk PREFIX`. The default destination is `output/<name>/`. Use `--output DIR` for an exact destination and `--build-dir DIR` for a separate build tree. Run `./build.sh --plugin NAME --help` for driver-specific flags. `./build_plugins.sh --plugin NAME` remains available.

RocksDB packages a distribution. KiteCache installs its library, header and CMake package. [Primary and Secondary example](rocksdb/examples/README.md) · [KiteCache example](../docs/guides/plugin-kitecache.md#run-the-example)

## Add an independent driver

Provide an executable `plugin/<name>/build.sh` that accepts `--sdk PREFIX`, `--output DIR` and `--help`. Names start with a lowercase letter and use lowercase letters, digits, underscores and hyphens. The launcher discovers the driver directly and preserves additional arguments and the exit status. The driver owns dependency initialization, compilation, tests and its output format. Independent builds do not require registration in the in-tree CMake selection. The core build defaults to an empty `KYTE_SDK_PLUGINS` list.

A plugin uses the public C ABI or its C++ wrapper and follows the SDK build's C++ standard library selection. [Blob SDK contract](../docs/design/sdk.md#blob-interface)
