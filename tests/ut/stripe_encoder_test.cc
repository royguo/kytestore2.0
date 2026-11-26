#include "../../src/sdk/stripe_encoder.h"

#include <cassert>

#include "kyte/protocol/uaw_redo.h"

namespace kytestore::tests::stripe_encoder {
using kyte::meta::Digest;
using kyte::protocol::UawRedo;

int Entry(int, char**) {
  kyte::meta::ChunkPlan plan;
  plan.ec = {2, 1, 8192};
  plan.packet_bytes = 4096;
  plan.key = {.chunk_id = 1234, .placement_revision = 2};
  plan.writer_epoch = 7;
  plan.replicas.resize(4);
  kyte::meta::UawProgress proof;
  proof.units.resize(4);
  blob::StripeEncoder encoder;
  std::string tail;
  uint64_t window = 0;
  auto partial = [&](std::string_view input, bool acknowledge, UawRedo::Kind kind) {
    auto step = encoder.Encode(plan, &proof, tail, input, window);
    const auto content = tail + std::string(input);
    Digest expected{};
    assert(EVP_Digest(content.data(), content.size(), expected.data(), nullptr, EVP_sha256(), nullptr));
    assert(!step.full && step.digest == expected);
    UawRedo record;
    assert(step.payloads[2].empty() && step.payloads[3] == step.protection[0]);
    assert(UawRedo::Decode(step.payloads[3], record) && record.digest == expected && record.kind == kind);
    assert(record.version == proof.version + 1 && record.previous_end == proof.units[3].valid_end);
    if (acknowledge) {
      encoder.Acknowledge(step);
      ++proof.version;
      proof.units[3].valid_end += step.payloads[3].size();
      window = step.window_start;
      tail.append(input);
    }
  };
  partial("discarded first attempt", false, UawRedo::Kind::Delta);
  partial("accepted prefix", true, UawRedo::Kind::Delta);
  partial("rejected suffix", false, UawRedo::Kind::Delta);
  partial("different retry", true, UawRedo::Kind::Delta);
  const std::string crossing(4096, 'x');
  partial(crossing, false, UawRedo::Kind::Snapshot);
  partial(crossing, true, UawRedo::Kind::Snapshot);
  const std::string last(8192 - tail.size(), 'z');
  auto full = encoder.Encode(plan, &proof, tail, last, window);
  assert(full.full && full.digest == Digest{} && full.payloads[0].empty() && full.payloads[1] == last);
  assert(full.payloads[2] == full.protection[0] && full.payloads[3].empty());
  encoder.Acknowledge(full);
  tail.clear();
  partial("next stripe", true, UawRedo::Kind::Delta);
  // Rotating a group with an unfinished stripe also replaces its acknowledged prefix.
  ++plan.key.chunk_id;
  tail.clear();
  proof = {};
  proof.units.resize(4);
  window = 0;
  partial("new group", true, UawRedo::Kind::Delta);
  return 0;
}
}  // namespace kytestore::tests::stripe_encoder
