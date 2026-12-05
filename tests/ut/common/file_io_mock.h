#pragma once
#include <photon/photon.h>

namespace kytestore::tests::file_io_mock {
// A test case runs in its own process. The mock completes positional I/O on that case's private regular files.
inline bool enabled = false;
inline uint64_t Engine() { return enabled ? photon::INIT_IO_NONE : photon::INIT_IO_LIBAIO; }
}  // namespace kytestore::tests::file_io_mock
