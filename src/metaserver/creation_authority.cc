#include "metaserver/creation_authority.h"

#include <openssl/hmac.h>
#include <unistd.h>

namespace kyte::meta {
Status CreationAuthority::Load(MetadataStore& store, const Call& call) try {
  std::call_once(loaded_, [&] {
    const StoreKey key{Table::CreationKey};
    std::optional<StoreRow> found;
    auto s = store.ReadOne(call, key, found);
    if (!s.ok()) throw StoreFailure{s};
    if (found) {
      key_ = std::get<CreationKeyRecord>(*found);
      return;
    }
    CreationKeyRecord generated, committed;
    if (::getentropy(generated.bytes.data(), generated.bytes.size()))
      throw StoreFailure{{KYTESTORE_IO_ERROR, "cannot generate private Create authority"}};
    // A cluster's first writer needs this key to operate. Use the foreground transaction so
    // shedding GC under load cannot reject it. Cache only the committed winner of concurrent inserts.
    s = store.Run(call, true, [&](Transaction& tx) -> Status {
      if (tx.InsertIfAbsent(key, generated)) {
        if (!tx.Keys({Table::Group}, {Table::Group, UINT64_MAX}, 1).empty())
          return {KYTESTORE_CORRUPTION, "existing Groups have lost their private Create authority"};
        committed = generated;
      } else
        committed = tx.Required<CreationKeyRecord>(key);
      return {};
    });
    if (!s.ok()) throw StoreFailure{s};
    key_ = committed;
  });
  return {};
} catch (const StoreFailure& e) {
  return e.status;
}

uint64_t CreationAuthority::Tag(const CreationKeyRecord& key, uint64_t cluster_id, uint64_t group) {
  std::array<unsigned char, 16> message{};
  for (size_t i = 0; i != 8; ++i) {
    message[i] = static_cast<unsigned char>(cluster_id >> (56 - i * 8));
    message[8 + i] = static_cast<unsigned char>(group >> (56 - i * 8));
  }
  std::array<unsigned char, 32> digest;
  unsigned size = 0;
  if (!HMAC(EVP_sha256(), key.bytes.data(), key.bytes.size(), message.data(), message.size(), digest.data(), &size) ||
      size != digest.size())
    throw StoreFailure{{KYTESTORE_INTERNAL, "cannot calculate private Create authority"}};
  uint64_t tag = 0;
  for (size_t i = 0; i != 8; ++i) tag = (tag << 8) | digest[i];
  return tag ? tag : 1;  // Zero identifies an untagged local Create.
}
uint64_t CreationAuthority::GroupFor(const InventoryUnit& unit) {
  kytestore::client::ChunkCreateProfile p;
  if (!unit.creation_tag || !unit.uid || !p.SetFlags(unit.profile)) return 0;
  if (p.replica_type == ReplicaType::Replica) return p.ec_shard_index == KYTESTORE_NO_EC_SHARD ? unit.id : 0;
  if ((p.replica_type != ReplicaType::EcUaw && p.replica_type != ReplicaType::EcAw) ||
      p.ec_shard_index >= ReadMapInfo::kMaxSlots || unit.id <= uint64_t(p.ec_shard_index) + 1)
    return 0;
  return unit.id - p.ec_shard_index - 1;
}
}  // namespace kyte::meta
