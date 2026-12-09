#pragma once

#include "fio.h"
#include "kytestore/c/status.h"

static int fio_status_errno(kytestore_status_t code) {
  switch (code) {
    case KYTESTORE_OK:
      return 0;
    case KYTESTORE_ALREADY_EXISTS:
      return EEXIST;
    case KYTESTORE_NOT_FOUND:
      return ENOENT;
    case KYTESTORE_NO_SPACE:
    case KYTESTORE_CHUNK_CAPACITY_EXCEEDED:
      return ENOSPC;
    case KYTESTORE_OUT_OF_MEMORY:
      return ENOMEM;
    case KYTESTORE_DEADLINE_EXCEEDED:
    case KYTESTORE_IO_TIMEOUT:
      return ETIMEDOUT;
    case KYTESTORE_CRC_FAILED:
    case KYTESTORE_CORRUPTION:
      return EBADMSG;
    case KYTESTORE_BUSY:
      return EBUSY;
    case KYTESTORE_INVALID_ARGUMENT:
    case KYTESTORE_OUT_OF_RANGE:
      return EINVAL;
    default:
      return EIO;
  }
}
static int job_error(struct thread_data* td, int error, const char* operation) {
  td_verror(td, error, operation);
  return error;
}
static int object_size(struct thread_data* td, struct fio_file* f) {
  if (!td->o.size || td->o.size > UINT64_MAX - td->o.start_offset || td->o.nr_files != 1)
    return job_error(td, EINVAL, "set one object and a finite size in bytes per job");
  f->real_file_size = td->o.start_offset + td->o.size;
  fio_file_set_size_known(f);
  return 0;
}
