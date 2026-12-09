#include <array>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>

#include "filesystem.h"

namespace kytestore_rocksdb::test {
static void Check(const IOStatus& s) {
  if (!s.ok()) throw std::runtime_error(s.ToString());
}
static void Expect(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}
static void Write(rocksdb::FileSystem& fs, const std::string& path, const std::string& bytes) {
  std::unique_ptr<rocksdb::FSWritableFile> file;
  Check(fs.NewWritableFile(path, {}, &file, nullptr));
  Check(file->Append(bytes, {}, nullptr));
  Check(file->Sync({}, nullptr));
  Check(file->Close({}, nullptr));
}
static std::string Read(rocksdb::FSRandomAccessFile& reader) {
  std::array<char, 32> scratch{};
  rocksdb::Slice slice;
  Check(reader.Read(0, scratch.size(), {}, &slice, scratch.data(), nullptr));
  return slice.ToString();
}
static void SeedDatabase(const Connection& connection, const std::filesystem::path& source, bool damage) {
  auto primary = std::make_shared<Catalog>();
  Check(primary->Connect(connection));
  Check(primary->Enter(Mode::Primary));
  auto writer = NewFileSystem(primary, Mode::Primary);
  Check(writer->CreateDirIfMissing("/db", {}, nullptr));
  for (const auto& entry : std::filesystem::directory_iterator(source)) {
    auto name = entry.path().filename().string();
    if (!entry.is_regular_file() || name == "LOCK" || name.starts_with("LOG")) continue;
    std::ifstream input(entry.path(), std::ios::binary);
    Expect(input.is_open(), "cannot open database fixture");
    std::string bytes{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
    if (damage && name.ends_with(".sst")) {
      Expect(bytes.size() > 16, "missing SST data block");
      bytes[8] ^= 1;  // Change the first data block while preserving its checksum and the footer.
    }
    Write(*writer, "/db/" + name, bytes);
  }
  Write(*writer, "/db/99999999.sst", "a compaction output still being written");
  writer.reset();
  Check(primary->Leave());
}
static void Run(const Connection& connection) {
  auto primary = std::make_shared<Catalog>();
  auto secondary = std::make_shared<Catalog>();
  Catalog maintenance;
  Check(primary->Connect(connection));
  Check(secondary->Connect(connection));
  Check(maintenance.Connect(connection));
  Check(primary->Enter(Mode::Primary));
  Check(secondary->Enter(Mode::Secondary));
  auto writer = NewFileSystem(primary, Mode::Primary);
  auto reader = NewFileSystem(secondary, Mode::Secondary);
  Check(writer->CreateDirIfMissing("/db", {}, nullptr));
  Expect(writer->CreateDir("/db/../elsewhere", {}, nullptr).IsInvalidArgument(), "escaped synthetic root");
  Write(*writer, "/db/000101.sst", "obsolete");
  Write(*writer, "/db/CURRENT", "old manifest");
  std::unique_ptr<rocksdb::FSRandomAccessFile> current, late;
  Check(reader->NewRandomAccessFile("/db/CURRENT", {}, &current, nullptr));

  // Observe a table number, then drop its live name before the Secondary issues its first open for that number.
  Check(reader->FileExists("/db/000101.sst", {}, nullptr));
  Check(writer->DeleteFile("/db/000101.sst", {}, nullptr));
  Check(reader->FileExists("/db/000101.sst", {}, nullptr));
  bool is_directory = true;
  Check(reader->IsDirectory("/db/000101.sst", {}, &is_directory, nullptr));
  Expect(!is_directory, "retired file changed type");
  Expect(writer->FileExists("/db/000101.sst", {}, nullptr).IsNotFound(), "retired file still live on Primary");
  Check(reader->NewRandomAccessFile("/db/000101.sst", {}, &late, nullptr));
  Expect(Read(*late) == "obsolete", "lost table between MANIFEST discovery and open");
  std::unique_ptr<rocksdb::FSWritableFile> reused;
  Expect(writer->NewWritableFile("/db/000101.sst", {}, &reused, nullptr).IsBusy(), "reused a retained file number");
  Write(*writer, "/db/new.tmp", "new manifest");
  Check(writer->RenameFile("/db/new.tmp", "/db/CURRENT", {}, nullptr));
  Expect(Read(*current) == "old manifest", "replacement changed a reader's file generation");
  std::unique_ptr<rocksdb::FSRandomAccessFile> newer;
  Check(reader->NewRandomAccessFile("/db/CURRENT", {}, &newer, nullptr));
  Expect(Read(*newer) == "new manifest", "new reader missed atomic replacement");

  std::vector<std::string> live;
  Check(reader->GetChildren("/db", {}, &live, nullptr));
  Expect(live == std::vector<std::string>{"CURRENT"}, "private or obsolete name leaked into listing");
  Expect(maintenance.Collect().IsBusy(), "collected while readers active");
  newer.reset();
  current.reset();
  late.reset();
  reader.reset();
  writer.reset();
  Check(secondary->Leave());
  Check(primary->Leave());
  Check(maintenance.Collect());
  std::vector<kytestore::BlobBinding> entries;
  Check(maintenance.List("retired/", &entries));
  Expect(entries.empty(), "retired files not collected");

  // Simulate interruption after the protective link committed and before the live name was removed.
  Check(primary->Enter(Mode::Primary));
  writer = NewFileSystem(primary, Mode::Primary);
  Write(*writer, "/db/000202.log", "wal");
  kytestore::BlobId id{};
  Check(primary->Find("files/000202.log", &id));
  Check(primary->Link(id, "retired/names/000202.log"));
  Check(writer->ReopenWritableFile("/db/000202.log", {}, &reused, nullptr));
  Check(reused->Append(" tail", {}, nullptr));
  Check(reused->Close({}, nullptr));
  reused.reset();
  Check(writer->DeleteFile("/db/000202.log", {}, nullptr));
  for (unsigned i = 0; i <= KYTESTORE_BLOB_NAME_PAGE_MAX; ++i) {
    Check(primary->Link(id, "staging/interrupted-" + std::to_string(i)));
  }
  writer.reset();
  Check(primary->Leave());
  Check(maintenance.Collect());
  Check(maintenance.List("staging/", &entries));
  Expect(entries.empty(), "offline collection left entries on the second page");
}
}  // namespace kytestore_rocksdb::test

int main(int argc, char** argv) {
  if (argc != 3 && argc != 4) return 2;
  kytestore_rocksdb::test::Run({argv[1], argv[2]});
  if (argc == 4) {
    kytestore_rocksdb::test::SeedDatabase({argv[1], std::string(argv[2]) + "/healthy"}, argv[3], false);
    kytestore_rocksdb::test::SeedDatabase({argv[1], std::string(argv[2]) + "/damaged"}, argv[3], true);
  }
}
