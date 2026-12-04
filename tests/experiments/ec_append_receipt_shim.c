// Load only in the fault experiment. Discard one already-successful receipt at an exact physical offset.
#include <dlfcn.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>

#include "kytestore/c/client.h"

static _Atomic uint64_t discard_offset = UINT64_MAX;
static _Atomic uint64_t discarded_bytes;

void kyte_trial_discard_receipt(uint64_t start) {
  atomic_store(&discarded_bytes, 0);
  atomic_store(&discard_offset, start);
}

uint64_t kyte_trial_discarded_bytes(void) { return atomic_load(&discarded_bytes); }

static kytestore_status_t filter(kytestore_status_t code, uint64_t offset, kytestore_append_info_t* info,
                                 kytestore_error_t* error) {
  if (code != KYTESTORE_OK || !info || !info->server_replied ||
      !atomic_compare_exchange_strong(&discard_offset, &offset, UINT64_MAX))
    return code;
  atomic_store(&discarded_bytes, info->request_length);
  info->server_replied = 0;
  info->assigned_offset = UINT64_MAX;
  info->observed_eof = UINT64_MAX;
  if (error) {
    error->cause_code = KYTESTORE_IO_TIMEOUT;
    strcpy(error->message, "trial discarded a successful physical receipt");
  }
  return KYTESTORE_OUTCOME_UNKNOWN;
}

kytestore_status_t kytestore_chunk_append_with_result(kytestore_client_t* c, uint64_t id, uint64_t uid, uint64_t offset,
                                                      const void* data, uint64_t size, kytestore_append_info_t* info,
                                                      kytestore_error_t* err) {
  __typeof__(&kytestore_chunk_append_with_result) next = dlsym(RTLD_NEXT, "kytestore_chunk_append_with_result");
  if (!next) abort();
  return filter(next(c, id, uid, offset, data, size, info, err), offset, info, err);
}

kytestore_status_t kytestore_chunk_appendv_with_result(kytestore_client_t* c, uint64_t id, uint64_t uid,
                                                       uint64_t offset, const struct iovec* data, size_t count,
                                                       kytestore_append_info_t* info, kytestore_error_t* err) {
  __typeof__(&kytestore_chunk_appendv_with_result) next = dlsym(RTLD_NEXT, "kytestore_chunk_appendv_with_result");
  if (!next) abort();
  return filter(next(c, id, uid, offset, data, count, info, err), offset, info, err);
}
