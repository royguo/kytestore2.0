#pragma once
#include "blob_assertions.h"
#include "blob_peer_fixture.h"

namespace kytestore::tests::blob_peer {
inline void PendingNamespaceDecisions(Sdk& sdk, const BlobPeers& peers, BlobId id) {
  using namespace blob_assertions;
  Check(sdk.UnlinkBlob(id, "seeded"), "wait for final unlink decision");
  Check(sdk.RenameBlob(id, "staged", "current", RenameMode::ReplaceExisting), "wait for displaced writer fence");
  const auto late = sdk.DeleteBlob(id);
  Require(late.code == KYTESTORE_OUTCOME_UNKNOWN && late.cause_code == KYTESTORE_DEADLINE_EXCEEDED,
          "unfinished deletion reported a definite outcome");
  Require(peers.RemovalCalls() == 3 && !peers.OperationChanged(),
          "pending poll replayed or changed the accepted mutation");
  const auto malformed = sdk.HardLinkBlob(id, "alias");
  Require(malformed.code == KYTESTORE_OUTCOME_UNKNOWN && malformed.cause_code == KYTESTORE_PROTOCOL_ERROR,
          "malformed mutation acknowledgement reported a definite outcome");
}
inline void ExclusiveNameCursor(Sdk& sdk, BlobId id) {
  using namespace blob_assertions;
  for (int i = 0; i < 4; ++i) {
    BlobNamePage page{{"old"}, true};
    auto s = sdk.ListBlobNames(id, "b", 2, page);
    Require(s.code == KYTESTORE_PROTOCOL_ERROR && page.names.empty() && !page.has_more,
            "invalid name page returned partial results");
  }
  // Once the corrupt directory peer recovers, resume at the original exclusive cursor.
  // A rejected page must never advance the caller past a live alias.
  BlobNamePage healthy;
  Check(sdk.ListBlobNames(id, "b", 2, healthy), "recover canonical aliases");
  Require(healthy.names == std::vector<std::string>{"c", "d"} && !healthy.has_more,
          "recovered name page skipped or duplicated an alias");
}
}  // namespace kytestore::tests::blob_peer
