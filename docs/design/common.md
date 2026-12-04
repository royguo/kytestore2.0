# Common utilities

Service and SDK implementations share these internal headers. Applications use the installed Blob SDK headers.

| Header | Use |
| --- | --- |
| [common/log.h](../../include/kytestore/common/log.h) | `LOG` and `LOG_EVERY_N_SECONDS` apply the level filter before evaluating formatting arguments. Logs include node, disk and local Chunk identity, plus the trace ID when supplied. |
| [common/text.h](../../include/kytestore/common/text.h) | `CStringView` borrows a fixed-width C field. `Writer` appends text, characters and decimal integers into caller-owned storage. `CopyCString` reserves a terminator. `Concat` joins borrowed pieces into an owned string. `AppendDecimal` appends to an existing string. |
| [common/system_util.h](../../include/kytestore/common/system_util.h) | `SystemUtil::MonotonicNanos/Micros/Millis` measure elapsed time in this process. `UnixNanos/Micros/Millis` produce epoch timestamps. `DeadlineAfter` adds a duration in the caller's units and saturates on overflow. |

`Writer::Size()` counts bytes actually stored. A short destination keeps the leading bytes, including a partial decimal field. Protocol encoders choose their own terminator, padding and overflow policy. `CopyCString` writes at most one less than the destination size and accepts empty storage. A borrowed view requires its source to stay alive through the call.

For example, a caller can format a metric value directly into a scratch buffer. Pass its written length to the consumer while the buffer is alive.

```cpp
#include <array>
#include <cstdint>
#include <string_view>

#include "kytestore/common/text.h"

void EmitReadBytes(uint64_t bytes, void (*emit)(std::string_view)) {
  std::array<char, 64> storage;
  kytestore::text::Writer line(storage);
  line.Append("read_bytes ");
  line.Decimal(bytes);
  line.Append('\n');
  emit({storage.data(), line.Size()});
}
```

The fixed-width control frame writes a decimal directly into the frame once it has proved that any 64-bit value fits. Its short-field path uses `Writer` to preserve the wire prefix at the capacity boundary. [Control frame encoder](../../src/common/control_frame.cc)

Use the database clock for catalog leases shared by multiple MetaServers. Use the coroutine runtime's clock for waits expressed in that runtime's time domain. The logger formats into a bounded stack buffer and emits each line with one write to the C stream.
