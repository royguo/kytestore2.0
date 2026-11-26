#include "tool.h"
#include "image_identity.h"
#include "kyte/chunk_journal_reader.h"
#include "kyte/photon_chunk_meta_checkpoint.h"
#include "kyte/protocol/metadata_format.h"
#include "kyte/protocol/spdk_mapping.h"
#include "kyte/store_identity.h"
#include <filesystem>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>

namespace kytestore::tools {
using namespace kyte::v2::local;

class OfflineDisk {
 public:
  Result Open(const Options& o, Report& out) {
    auto result = metadata_.OpenForInspection(o.meta_dir);
    if (!result.ok()) return result;
    out.fields = {{"node_id", metadata_.node_id()}, {"disk_id", metadata_.disk_id()}};
    const auto path = std::filesystem::path(o.data_dir) / "device.img";
    image_.value = ::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
    if (image_.value < 0) return IoUtil::Error("open existing SPDK AIO image");
    if (flock(image_.value, LOCK_SH | LOCK_NB) < 0) {
      if (errno == EWOULDBLOCK) return {Code::kBusy, "data image has a live owner"};
      return IoUtil::Error("lock image for inspection");
    }
    struct stat st {};
    if (fstat(image_.value, &st) < 0) return IoUtil::Error("stat data image");
    if (!S_ISREG(st.st_mode) || st.st_size <= 0 || st.st_size % kPageBytes)
      return IoUtil::Corrupt("invalid SPDK AIO image size or type");
    DiskIdentityFormat::Record record;
    int rc = kyte_read_image_identity(image_.value, st.st_size, SpdkMappingFormat::kStoreType,
                                      SpdkMappingFormat::kIdentityAttr, record.data(), record.size());
    if (rc == -ENOTSUP) return {Code::kUnsupported, "unsupported SPDK image type or identity layout"};
    if (rc == -EILSEQ) return IoUtil::Corrupt("invalid SPDK superblock or super blob identity");
    if (rc) {
      errno = -rc;
      return IoUtil::Error("read SPDK identity");
    }
    std::string disk, node;
    uint64_t upper = 0;
    if (!DiskIdentityFormat::Decode({record.data(), record.size()}, disk, node, upper))
      return IoUtil::Corrupt("invalid image disk identity CRC or format");
    if (disk != metadata_.disk_id() || node != metadata_.node_id()) {
      out.fields.emplace_back("image_disk_id", disk);
      out.fields.emplace_back("image_node_id", node);
      return {Code::kConflict, "data image and metadata directory belong to different identities"};
    }
    out.fields.emplace_back("image_bytes", uint64_t(st.st_size));
    out.fields.emplace_back("image_write_seq_limit", upper);
    reader_.directory_fd = metadata_.fd();
    reader_.active.value =
        openat(metadata_.fd(), "chunk_op_journal", O_RDONLY | O_DIRECT | O_CLOEXEC | O_NONBLOCK | O_NOFOLLOW);
    if (reader_.active.value < 0)
      return errno == ENOENT ? IoUtil::Corrupt("active journal is missing")
                             : IoUtil::Error("open active journal");
    result = ChunkJournalReader::Header(reader_.active.value, disk, reader_.segment);
    if (!result.ok()) return result;
    out.fields.emplace_back("active_base_sn", reader_.segment.base_chunk_journal_sn);
    out.fields.emplace_back("last_sn", reader_.segment.last_chunk_journal_sn);
    result = reader_.ReadCheckpointHead(disk, head_);
    if (result.ok()) {
      out.fields.emplace_back("checkpoint_generation", head_.current.generation);
      out.fields.emplace_back("checkpoint_cutoff_sn", head_.current.cutoff);
      out.fields.emplace_back("previous_generation", head_.previous.generation);
    }
    return result;
  }

  Result Journal(const Options& o, Report& out) const {
    const uint64_t last = reader_.segment.last_chunk_journal_sn;
    const auto floor = std::min(head_.previous.cutoff, reader_.segment.base_chunk_journal_sn);
    out.fields.emplace_back("retained_after_sn", floor);
    uint64_t after = std::max(floor, last > o.limit ? last - o.limit : 0);
    if (o.from_sn) after = *o.from_sn - 1;
    if (after < floor) return {Code::kOutOfRange, "start precedes the retained recovery window"};
    if (after > last) return {Code::kOutOfRange, "start is beyond the journal tail"};
    const auto end = after + std::min(o.limit, last - after);
    auto& records = out.tables["records"];
    auto result = reader_.Visit(metadata_.disk_id(), after, end, [&](const JournalRecord& r) {
      const char* operation = "state_update";
      if (r.logical_delete_sn)
        operation = "physical_deleted";
      else if (r.status == ChunkStatus::LogicalDeleted)
        operation = "logical_deleted";
      else if (r.install)
        operation = "install";
      else if (r.replaces_unique_id)
        operation = "replace";
      records.push_back({{"chunk_journal_sn", r.chunk_journal_sn},
                         {"chunk_id", r.id},
                         {"unique_id", r.unique_id},
                         {"writer_epoch", r.control.freeze.writer_epoch},
                         {"freeze_operation_id", r.control.freeze.freeze_operation_id},
                         {"operation", operation},
                         {"state", kChunkStatusNames[size_t(r.status.Summary())]},
                         {"logical_bytes", r.length},
                         {"physical_delete_of_sn", r.logical_delete_sn},
                         {"replaced_unique_id", r.replaces_unique_id},
                         {"install", uint64_t(r.install)}});
      return Result{};
    });
    if (result.ok() && end < last) out.fields.emplace_back("next_sn", end + 1);
    return result;
  }

  Result Check(const Options& o, Report& out) const {
    // Startup validates the entire active segment, including records covered by the checkpoint.
    auto result =
        reader_.Visit(metadata_.disk_id(), reader_.segment.base_chunk_journal_sn,
                      reader_.segment.last_chunk_journal_sn, [](const JournalRecord&) { return Result{}; });
    if (!result.ok()) return result;
    auto& candidates = out.tables["recovery_paths"];
    auto check = [&](ChunkMetaCheckpointRef ref) {
      MetadataOptions limits;
      limits.max_bytes = o.metadata_memory_mib << 20;
      MetadataBudget budget(limits);
      MemoryLocalKV kv(0, &budget);
      Result checked;
      if (ref.generation) {
        const auto path =
            std::filesystem::path(o.meta_dir) / ChunkMetaCheckpointFormat::FileName(ref.generation);
        ChunkMetaCheckpointInfo info;
        JournalAnchor anchor{ref.cutoff, ref.generation, reader_.segment.last_chunk_journal_sn};
        checked = PhotonChunkMetaCheckpoint::Load(path.string(), metadata_.disk_id(), kv, info, &anchor);
      }
      if (checked.ok()) checked = reader_.ReplayDirectory(metadata_.disk_id(), ref.cutoff, kv);
      Row row{{"generation", ref.generation},
              {"cutoff_sn", ref.cutoff},
              {"code", client::CodeName(checked.code)}};
      if (checked.ok())
        row.emplace_back("records_after_replay", kv.Metadata().records);
      else
        row.emplace_back("message", checked.message);
      candidates.push_back(std::move(row));
      return checked;
    };
    const auto current = check(head_.current);
    if (!head_.current.generation) return current;
    const auto previous = check(head_.previous);
    if (current.ok() || previous.ok())
      out.fields.emplace_back("validated_generation",
                              current.ok() ? head_.current.generation : head_.previous.generation);
    if (!current.ok())
      return current.code == Code::kNotFound ? IoUtil::Corrupt("referenced current checkpoint missing")
                                             : current;
    if (!previous.ok() && previous.code == Code::kNotFound)
      return IoUtil::Corrupt("referenced previous checkpoint missing");
    return previous;
  }

 private:
  DiskMetadataDirectory metadata_;
  IoUtil::Fd image_;
  ChunkJournalReader reader_;
  ChunkMetaCheckpointHead head_{};
};

Result ChunkTools::Offline(const Options& o, Report& out) {
  OfflineDisk disk;
  auto result = disk.Open(o, out);
  if (!result.ok()) return result;
  return o.command == Command::JournalInspect ? disk.Journal(o, out) : disk.Check(o, out);
}
}  // namespace kytestore::tools
