# SDK plugins

SDK plugins adapt application storage interfaces to KyteStore's public Blob API. Each plugin owns its dependencies and builds against `KyteStore::sdk`. The Blob SDK can also be used directly.

| Plugin name | Integration |
| --- | --- |
| [`rocksdb`](rocksdb/README.md) | Independently built RocksDB distribution for one Primary and multiple Secondary instances |
| [`cache`](cache/README.md) | Namespace-isolated Cache instance initialization, durable geometry and leased peer membership |
| [`object`](object/README.md) | Reserved in-process object SDK for applications that address data by key |

From the repository root, run `./build_plugins.sh --plugin rocksdb` after building the SDK. The launcher calls `plugin/<name>/build.sh` with the installed SDK and the plugin output directory. Each independently packaged plugin provides this entry point and accepts `--sdk` and `--output`. RocksDB publishes its archive to `output/rocksdb/`. [Primary and Secondary example](rocksdb/examples/README.md)

For an independent build, run `plugin/rocksdb/build.sh --sdk SDK_PREFIX`. The core build's `KYTE_SDK_PLUGINS` option defaults to empty.

A plugin uses the public C ABI or its C++ wrapper and follows the SDK build's C++ standard library selection. [Blob SDK contract](../docs/design/sdk.md#blob-interface)
