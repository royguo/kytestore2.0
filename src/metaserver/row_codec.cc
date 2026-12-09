#include "metaserver/row_codec.h"

#include "metaserver/record_format.h"

namespace kyte::meta {
std::string RowCodec::Key(const StoreKey& key) {
  if (key.table > Table::Last || key.name.size() > KYTESTORE_BLOB_NAME_MAX_BYTES)
    throw StoreFailure{{KYTESTORE_INVALID_ARGUMENT, "invalid MS storage key"}};
  std::string out;
  out.reserve(17 + key.name.size());
  out.push_back(static_cast<char>(key.table));
  RecordFormat::Ordered(out, key.owner);
  RecordFormat::Ordered(out, key.index);
  out.append(key.name);
  return out;
}

StoreKey RowCodec::ReadKey(std::string_view key) {
  if (key.size() < 17 || key.size() > 17 + KYTESTORE_BLOB_NAME_MAX_BYTES ||
      static_cast<uint8_t>(key.front()) > static_cast<uint8_t>(Table::Last))
    RecordFormat::Invalid();
  StoreKey result{static_cast<Table>(key.front())};
  for (size_t i = 1; i <= 8; ++i) result.owner = (result.owner << 8) | static_cast<uint8_t>(key[i]);
  for (size_t i = 9; i <= 16; ++i) result.index = (result.index << 8) | static_cast<uint8_t>(key[i]);
  result.name = key.substr(17);
  return result;
}

std::string RowCodec::Encode(uint64_t cluster_id, std::string_view key, const StoreRow& row) {
  if (row.index() != RecordFormat::RowType(static_cast<Table>(key.front()))) RecordFormat::Invalid();
  RowWriter writer;
  writer(RecordFormat::kVersion, row);
  writer(RecordFormat::Checksum(cluster_id, key, writer.data));
  return std::move(writer.data);
}

StoreRow RowCodec::Decode(uint64_t cluster_id, std::string_view key, std::string_view bytes) {
  if (bytes.size() < 6 || bytes.size() > RecordFormat::kMaxBytes) RecordFormat::Invalid();
  auto payload = bytes.substr(0, bytes.size() - 4);
  RowReader trailer(bytes.substr(payload.size()));
  uint32_t crc;
  trailer(crc);
  if (crc != RecordFormat::Checksum(cluster_id, key, payload))
    throw StoreFailure{{KYTESTORE_CORRUPTION, "MS record checksum mismatch"}};
  RowReader reader(payload);
  uint8_t version;
  reader(version);
  if (version != RecordFormat::kVersion ||
      static_cast<uint8_t>(reader.bytes.front()) != RecordFormat::RowType(static_cast<Table>(key.front())))
    RecordFormat::Invalid();
  StoreRow row;
  reader(row);
  if (!reader.bytes.empty()) RecordFormat::Invalid();
  return row;
}
}  // namespace kyte::meta
