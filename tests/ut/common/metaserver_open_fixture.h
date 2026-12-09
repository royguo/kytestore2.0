#pragma once

#include "metaserver_fixture.h"

namespace kytestore::tests::meta_fixture {
// Input to the real OpenWrite transaction over an independently seeded, fully published map.
struct WriterOpenFixture {
  BlobId blob;           // Namespace and sequence of the fully mapped test Blob.
  uint64_t session;      // Live session which will acquire the first writer epoch.
  size_t groups;         // Number of distinct, full, sealed Groups in the expected mapping page.
  uint64_t group_bytes;  // User payload bytes per full Group in this geometry.
  size_t slots;          // Physical units per Group including UAW redo units.

  static void Configure(Fixture&);
  static WriterOpenFixture Seed(Fixture&, MetadataStore&, size_t groups, const std::string& name,
                                kytestore::BlobCreateOptions layout = {0, ReplicaType::EcUaw, {}, {8, 3, 512U << 10}});
  // Lose the committed writer reply, change a live route, then replay the original decision on a fresh service.
  static size_t VerifyReplay(MetadataStore& primary, MetadataStore& peer, uint64_t cluster_id);
  void Check(const Decision<WriteView>&) const;
};
}  // namespace kytestore::tests::meta_fixture
