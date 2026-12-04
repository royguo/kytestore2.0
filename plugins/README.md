# SDK plugins

SDK plugins adapt application storage interfaces to KyteStore's public Blob API. Each plugin owns its dependencies and builds against `KyteStore::sdk`. The Blob SDK can also be used directly.

| Plugin name | Reserved integration |
| --- | --- |
| [`rocksdb`](rocksdb/README.md) | RocksDB FileSystem adapter for Primary and Secondary instances |
| [`object`](object/README.md) | In-process object SDK for applications that address data by key |

`KYTE_SDK_PLUGINS` selects a semicolon-separated list of names at CMake configuration time. Its default is empty. The root `build.sh` forwards CMake options after `--`. Both names above are reserved. Selecting either one stops configuration with a diagnostic until that directory provides a build target.

A plugin uses the public C ABI or its C++ wrapper and follows the SDK build's C++ standard library selection. [Blob SDK contract](../docs/design/sdk.md#blob-interface)
