// fio issues one synchronous call per job. Distinct jobs can drive independent Chunk writers concurrently.
#include <arpa/inet.h>

#include "common.h"
#include "kytestore/c/client.h"

struct chunk_file {
  uint64_t id;    // Numeric Chunk ID supplied as fio's filename.
  uint64_t uid;   // Exact disk incarnation returned by Create or GetInfo.
  uint64_t next;  // End of the last confirmed write in this job.
};

static bool positive_number(const char* s, uint64_t* value) {
  if (!s || *s < '0' || *s > '9') return false;
  char* end;
  errno = 0;
  *value = strtoull(s, &end, 10);
  return !errno && !*end && *value;
}

static int chunk_init(struct thread_data* td) {
  if (td_trim(td) || td_rw(td) || (td_write(td) && td_random(td)) || td->o.unlink || td->o.iodepth != 1)
    return job_error(td, EINVAL, "use read, randread or sequential write with iodepth=1; use jobs for concurrency");
  const char* address = getenv("KYTE_CS_ENDPOINT");
  const char* colon = address ? strchr(address, ':') : NULL;
  char host[INET_ADDRSTRLEN] = {0};
  uint64_t port;
  struct in_addr ip;
  if (!colon || colon - address >= sizeof(host) || !positive_number(colon + 1, &port) || port > UINT16_MAX)
    return job_error(td, EINVAL, "set KYTE_CS_ENDPOINT to IPv4:port");
  memcpy(host, address, colon - address);
  if (inet_pton(AF_INET, host, &ip) != 1) return job_error(td, EINVAL, "invalid CS IPv4 address");
  kytestore_client_options_t options;
  kytestore_client_options_init(&options);
  options.host = host;
  options.port = port;
  kytestore_client_t* client = NULL;
  kytestore_error_t error = {0};
  kytestore_status_t s = kytestore_client_open(&options, &client, &error);
  if (s) return job_error(td, fio_status_errno(s), kytestore_status_label(s));
  td->io_ops_data = client;
  return 0;
}

static int chunk_open(struct thread_data* td, struct fio_file* f) {
  struct chunk_file* file = calloc(1, sizeof(*file));
  if (!file) return ENOMEM;
  uint64_t end = f->file_offset + f->io_size;
  kytestore_status_t s = KYTESTORE_INVALID_ARGUMENT;
  kytestore_error_t e = {0};
  if (positive_number(f->file_name, &file->id) && end >= f->file_offset) {
    if (td_write(td) && !td->o.verify_only) {
      // A benchmark must own its write destination. A collision or indeterminate Create stops the job.
      if (!f->file_offset && end)
        s = kytestore_chunk_create_unit(td->io_ops_data, file->id, end, 0, KYTESTORE_REPLICA, KYTESTORE_NO_EC_SHARD,
                                        &file->uid, &e);
    } else {
      kytestore_chunk_info_t info = {.struct_size = sizeof(info), .version = KYTESTORE_CHUNK_INFO_VERSION};
      s = kytestore_chunk_get_info(td->io_ops_data, file->id, &info, &e);
      if (!s && end > info.readable_end) s = KYTESTORE_OUT_OF_RANGE;
      file->uid = info.unique_id;
    }
  }
  if (s) {
    free(file);
    return job_error(td, fio_status_errno(s), kytestore_status_label(s));
  }
  f->engine_data = file;
  return 0;
}
static enum fio_q_status chunk_queue(struct thread_data* td, struct io_u* io) {
  struct chunk_file* file = io->file->engine_data;
  kytestore_error_t e = {0};
  kytestore_status_t s = KYTESTORE_INVALID_ARGUMENT;
  uint64_t bytes = 0;
  if (io->ddir == DDIR_READ) {
    s = kytestore_chunk_read_unit(td->io_ops_data, file->id, file->uid, io->offset, io->xfer_buf, io->xfer_buflen,
                                  &bytes, &e);
    if (!s && bytes != io->xfer_buflen) s = KYTESTORE_IO_ERROR;
  } else if (io->ddir == DDIR_WRITE && io->offset == file->next) {
    s = kytestore_chunk_append(td->io_ops_data, file->id, file->uid, file->next, io->xfer_buf, io->xfer_buflen, &e);
    if (!s) file->next += io->xfer_buflen;
  } else if (ddir_sync(io->ddir)) {
    s = kytestore_chunk_sync(td->io_ops_data, file->id, file->uid, file->next, &e);
  }
  io->error = fio_status_errno(s);
  io->resid = s ? io->xfer_buflen : 0;
  return FIO_Q_COMPLETED;
}
static int chunk_close(struct thread_data* td, struct fio_file* f) {
  free(f->engine_data);
  f->engine_data = NULL;
  return 0;
}
static int chunk_unlink(struct thread_data* td, struct fio_file* f) {
  return job_error(td, ENOTSUP, "Chunk deletion is an explicit lifecycle operation");
}
static void chunk_cleanup(struct thread_data* td) {
  kytestore_client_close(td->io_ops_data);
  td->io_ops_data = NULL;
}
struct ioengine_ops ioengine = {
    .name = "kytestore_chunk",
    .version = FIO_IOOPS_VERSION,
    .flags = FIO_SYNCIO | FIO_DISKLESSIO | FIO_NOEXTEND | FIO_NODISKUTIL | FIO_NOFILEHASH | FIO_NO_OFFLOAD,
    .init = chunk_init,
    .cleanup = chunk_cleanup,
    .get_file_size = object_size,
    .open_file = chunk_open,
    .close_file = chunk_close,
    .queue = chunk_queue,
    .unlink_file = chunk_unlink};
