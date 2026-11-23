#include "image_identity.h"
#include "lib/blob/blobstore.h"
#include "spdk/crc32.h"
#include <errno.h>
#include <string.h>
#include <unistd.h>

/* Loading and unloading a blobstore can write allocation metadata. Use the
 * pinned SPDK on-disk definitions to read just the two identity pages. */
static int read_page(int fd, uint64_t page, void *data) {
  ssize_t n;
  do {
    n = pread(fd, data, SPDK_BS_PAGE_SIZE, (off_t)(page * SPDK_BS_PAGE_SIZE));
  } while (n < 0 && errno == EINTR);
  if (n < 0) return -errno;
  return n == SPDK_BS_PAGE_SIZE ? 0 : -EILSEQ;
}

static uint32_t page_crc(void *page) {
  return ~spdk_crc32c_update(page, SPDK_BS_PAGE_SIZE - sizeof(uint32_t), UINT32_MAX);
}

int kyte_read_image_identity(int fd, uint64_t bytes, const char *store_type, const char *attr, void *output,
                             size_t output_size) {
  struct spdk_bs_super_block super;
  int rc = read_page(fd, 0, &super);
  if (rc) return rc;
  if (memcmp(super.signature, SPDK_BS_SUPER_BLOCK_SIG, sizeof(super.signature)) ||
      page_crc(&super) != super.crc)
    return -EILSEQ;
  if (super.version != SPDK_BS_VERSION || super.md_page_size != SPDK_BS_PAGE_SIZE ||
      strncmp(super.bstype.bstype, store_type, sizeof(super.bstype.bstype)))
    return -ENOTSUP;
  const uint32_t slot = bs_blobid_to_page(super.super_blob);
  if (super.super_blob == SPDK_BLOBID_INVALID || slot >= super.md_len || !super.md_start ||
      (uint64_t)super.md_start + super.md_len > bytes / SPDK_BS_PAGE_SIZE || super.size > bytes)
    return -EILSEQ;
  struct spdk_blob_md_page page;
  rc = read_page(fd, (uint64_t)super.md_start + slot, &page);
  if (rc) return rc;
  if (page_crc(&page) != page.crc || page.id != super.super_blob || page.sequence_num) return -EILSEQ;
  /* Our zero-cluster identity blob has one xattr and a single metadata page. */
  if (page.next != SPDK_INVALID_MD_PAGE) return -ENOTSUP;
  const size_t key_size = strlen(attr);
  size_t offset = 0;
  bool found = false;
  while (sizeof(page.descriptors) - offset >= sizeof(struct spdk_blob_md_descriptor)) {
    const uint8_t *start = page.descriptors + offset;
    struct spdk_blob_md_descriptor desc;
    memcpy(&desc, start, sizeof(desc));
    if (desc.type == SPDK_MD_DESCRIPTOR_TYPE_PADDING && !desc.length) break;
    offset += sizeof(desc);
    if (desc.length > sizeof(page.descriptors) - offset) return -EILSEQ;
    if (desc.type == SPDK_MD_DESCRIPTOR_TYPE_XATTR) {
      struct spdk_blob_md_descriptor_xattr x;
      if (sizeof(desc) + desc.length < sizeof(x)) return -EILSEQ;
      memcpy(&x, start, sizeof(x));
      if (sizeof(x) + (size_t)x.name_length + x.value_length != sizeof(desc) + desc.length) return -EILSEQ;
      const uint8_t *name = start + sizeof(x);
      if (x.name_length == key_size && !memcmp(name, attr, key_size)) {
        if (found || x.value_length != output_size) return -EILSEQ;
        memcpy(output, name + key_size, output_size);
        found = true;
      }
    }
    offset += desc.length;
  }
  return found ? 0 : -EILSEQ;
}
