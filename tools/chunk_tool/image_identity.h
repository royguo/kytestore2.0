#pragma once
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif
/* Read the KyteStore identity xattr from the super blob of a locked SPDK image.
 * Returns zero or a negative errno. The caller validates the xattr's own CRC. */
int kyte_read_image_identity(int fd, uint64_t bytes, const char *store_type, const char *attr, void *output,
                             size_t output_size);
#ifdef __cplusplus
}
#endif
