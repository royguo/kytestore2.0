#include <rocksdb/convenience.h>
#include <rocksdb/env.h>
#include <rocksdb/sst_dump_tool.h>
#include <rocksdb/sst_file_reader.h>

#include <iostream>
#include <string_view>

#include "inspection.h"

namespace kytestore_rocksdb {
// Upstream sst_dump prints block checksum failures but can still return success.
// Online verification must propagate the status of every SST in the requested set.
static rocksdb::Status VerifyOnline(const std::string& path) {
  rocksdb::Options options;
  std::shared_ptr<rocksdb::Env> guard;
  auto status = rocksdb::Env::CreateFromUri(rocksdb::ConfigOptions{}, "", kInspectionFs, &options.env, &guard);
  if (!status.ok()) return status;
  std::vector<std::string> files;
  if (path == "/db") {
    // A flush or compaction creates SST names before it publishes them in the MANIFEST.
    options.max_open_files = -1;
    options.compression = rocksdb::kNoCompression;
    std::unique_ptr<rocksdb::DB> secondary;
    status = rocksdb::DB::OpenAsSecondary(options, path, kInspectionLog, &secondary);
    if (!status.ok()) return status;
    std::vector<rocksdb::LiveFileMetaData> tables;
    secondary->GetLiveFilesMetaData(&tables);
    for (const auto& table : tables) files.push_back(path + "/" + table.relative_filename);
    status = secondary->Close();
    if (!status.ok()) return status;
    if (files.empty()) return rocksdb::Status::NotFound("no SST files", path);
  } else {
    files.push_back(path);
  }
  for (const auto& file : files) {
    rocksdb::SstFileReader reader(options);
    status = reader.Open(file);
    if (status.ok()) status = reader.VerifyChecksum();
    if (!status.ok()) {
      std::cerr << file << ": ";
      return status;
    }
    std::cout << file << " OK\n";
  }
  return rocksdb::Status::OK();
}
}  // namespace kytestore_rocksdb

int main(int argc, char** argv) {
  if (argc == 3 && std::string_view(argv[1]) == "--kyte-verify") {
    auto status = kytestore_rocksdb::VerifyOnline(argv[2]);
    if (!status.ok()) std::cerr << status.ToString() << '\n';
    return status.ok() ? 0 : 1;
  }
  return rocksdb::SSTDumpTool().Run(argc, argv);
}
