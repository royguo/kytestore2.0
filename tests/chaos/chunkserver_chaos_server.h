#pragma once
#include <libaio.h>
#include <sys/types.h>

#include <cstdint>
#include <optional>
namespace kytestore::chaos {
// Linked exclusively into the chaos executable. Plans arm after fixture setup.
class ChaosServer {
 public:
  static int Run(int argc, char** argv);
  static int Submit(io_context_t context, long count, iocb** requests);
  static int Flush(int fd);
  static bool TargetsRead(uint64_t offset) { return read_offset && *read_offset == offset; }

 private:
  static bool IsImage(int fd);
  inline static dev_t image_device = 0;
  inline static ino_t image_inode = 0;
  inline static std::optional<uint64_t> read_offset;
};
}  // namespace kytestore::chaos
