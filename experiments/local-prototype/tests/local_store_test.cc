#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>

#include "kyte/local_chunk_volume.h"
#include "kyte/local_fragment_store.h"
#include "kyte/local_protected_io.h"
#include "kyte/reference_ec.h"
using namespace kyte::v2;
void Require(bool value) {
  if (!value) throw std::runtime_error("test assertion failed");
}
void WrongThread(LocalFragmentStore* store, const FragmentRef* ref, bool* result) {
  try {
    store->Read(*ref);
  } catch (const std::logic_error&) {
    *result = true;
  }
}
void TestPolicy() {
  Require(Protection::Ec(8, 3).PhysicalBytes(4096) == 45056);
  Require(Protection::Ec(4, 2).PhysicalBytes(16384) == 24576);
  Require(Protection::Replicas(3).PhysicalBytes(4096) == 12288);
  bool failed = false;
  try {
    Protection::Ec(0, 2).Validate();
  } catch (const std::invalid_argument&) {
    failed = true;
  }
  Require(failed);
  failed = false;
  try {
    Protection::Replicas(0).Validate();
  } catch (const std::invalid_argument&) {
    failed = true;
  }
  Require(failed);
  ValidateRange(1ULL << 32, 4096, 4096);
  failed = false;
  try {
    ValidateRange(8192, 4096, 8192);
  } catch (const std::invalid_argument&) {
    failed = true;
  }
  Require(failed);
}
void EnumerateRecovery(const Protection& p, const std::vector<EcShard>& all, const std::vector<uint8_t>& input,
                       size_t next, std::vector<EcShard>* selected) {
  if (selected->size() == p.data) {
    Require(DecodeReferenceEc(p, input.size(), *selected) == input);
    auto reversed = *selected;
    std::reverse(reversed.begin(), reversed.end());
    Require(DecodeReferenceEc(p, input.size(), reversed) == input);
    return;
  }
  for (size_t i = next; i < all.size(); ++i) {
    selected->push_back(all[i]);
    EnumerateRecovery(p, all, input, i + 1, selected);
    selected->pop_back();
  }
}
void TestEc() {
  const Protection policies[] = {Protection::Ec(2, 1), Protection::Ec(4, 2), Protection::Ec(8, 3)};
  for (const Protection& p : policies) {
    std::vector<uint8_t> input(4096 * 3);
    for (size_t i = 0; i < input.size(); ++i) input[i] = static_cast<uint8_t>((i * 73 + i / 4096) % 251);
    auto shards = EncodeReferenceEc(p, input);
    std::vector<EcShard> selected;
    EnumerateRecovery(p, shards, input, 0, &selected);
    std::vector<uint8_t> full(size_t(p.data) * 4096);
    for (size_t i = 0; i < full.size(); ++i) full[i] = static_cast<uint8_t>((i * 47 + i / 4096 + 1) % 255 + 1);
    const auto full_shards = EncodeReferenceEc(p, full);
    EnumerateRecovery(p, full_shards, full, 0, &selected);
    bool failed = false;
    try {
      DecodeReferenceEc(p, input.size(), {shards[0]});
    } catch (const std::invalid_argument&) {
      failed = true;
    }
    Require(failed);
    shards[1].index = shards[0].index;
    failed = false;
    try {
      DecodeReferenceEc(p, input.size(), shards);
    } catch (const std::invalid_argument&) {
      failed = true;
    }
    Require(failed);
  }
}
void TestLocal(const std::string& root) {
  std::vector<Disk> disks{{"disk-a", root + "/nested/a"}, {"disk-b", root + "/b"}};
  std::vector<uint8_t> bytes(8192, 71);
  FragmentRef ref;
  {
    LocalFragmentStore store(disks);
    ref = store.Put("disk-a", "frag-1", bytes);
    Require(store.Read(ref) == bytes);
    auto other = store.Put("disk-b", "frag-1", bytes);
    Require(store.Read(other) == bytes);
    bool bad_size = false;
    try {
      store.Put("disk-a", "bad-size", std::vector<uint8_t>(4095));
    } catch (const std::invalid_argument&) {
      bad_size = true;
    }
    Require(bad_size);
    Require(!std::filesystem::exists(root + "/nested/a/bad-size"));
    bool failed = false;
    try {
      store.Put("disk-a", "frag-1", std::vector<uint8_t>(8192, 2));
    } catch (const std::runtime_error&) {
      failed = true;
    }
    Require(failed);
    Require(store.Read(ref) == bytes);
    failed = false;
    try {
      store.Put("disk-a", "../escape", bytes);
    } catch (const std::invalid_argument&) {
      failed = true;
    }
    Require(failed);
    bool wrong_thread = false;
    std::thread t(WrongThread, &store, &ref, &wrong_thread);
    t.join();
    Require(wrong_thread);
  }
  {
    LocalFragmentStore reopened(disks);
    Require(reopened.Read(ref) == bytes);
  }
  std::filesystem::copy_file(root + "/nested/a/frag-1", root + "/nested/a/wrong-id");
  {
    LocalFragmentStore store(disks);
    bool mismatch = false;
    try {
      store.Read({"disk-a", "wrong-id", 8192});
    } catch (const std::runtime_error&) {
      mismatch = true;
    }
    Require(mismatch);
  }
  std::filesystem::resize_file(root + "/b/frag-1", 100);
  {
    LocalFragmentStore store(disks);
    bool truncated = false;
    try {
      store.Read({"disk-b", "frag-1", 8192});
    } catch (const std::runtime_error&) {
      truncated = true;
    }
    Require(truncated);
  }
  {
    std::fstream file(root + "/nested/a/frag-1", std::ios::in | std::ios::out | std::ios::binary);
    file.seekp(300);
    file.put(0);
  }
  {
    LocalFragmentStore store(disks);
    bool failed = false;
    try {
      store.Read(ref);
    } catch (const std::runtime_error&) {
      failed = true;
    }
    Require(failed);
    store.Remove(ref);
    store.Remove(ref);
  }
}
void TestProtectedIo(const std::string& root) {
  std::vector<Disk> disks;
  for (int i = 0; i < 11; ++i)
    disks.push_back({"shard-" + std::to_string(i), root + "/protected/" + std::to_string(i)});
  std::vector<uint8_t> input(12288);
  for (size_t i = 0; i < input.size(); ++i) input[i] = static_cast<uint8_t>(i % 251);
  LocalProtectedIo io(disks);
  auto ec = io.Write("ec", input, Protection::Ec(8, 3));
  auto replica = io.Write("replica", input, Protection::Replicas(3));
  Require(io.Read(ec) == input);
  Require(io.Read(replica) == input);
  LocalFragmentStore files(disks);
  for (int i = 0; i < 3; ++i) files.Remove(ec.shards[i].fragment);
  for (int i = 0; i < 2; ++i) files.Remove(replica.shards[i].fragment);
  LocalProtectedIo reopened(disks);
  Require(reopened.Read(ec) == input);
  Require(reopened.Read(replica) == input);
  files.Remove(ec.shards[3].fragment);
  bool failed = false;
  try {
    reopened.Read(ec);
  } catch (const std::runtime_error&) {
    failed = true;
  }
  Require(failed);
  auto corrupt = io.Write("corrupt", input, Protection::Ec(4, 2));
  auto swapped = corrupt;
  std::swap(swapped.shards[0].index, swapped.shards[1].index);
  failed = false;
  try {
    io.Read(swapped);
  } catch (const std::invalid_argument&) {
    failed = true;
  }
  Require(failed);
  auto fewer_disks = disks;
  fewer_disks.erase(fewer_disks.begin());
  LocalProtectedIo missing_disk(fewer_disks);
  Require(missing_disk.Read(corrupt) == input);
  {
    std::fstream f(disks[0].path + "/corrupt-0", std::ios::binary | std::ios::in | std::ios::out);
    f.seekp(300);
    f.put(0);
  }
  Require(io.Read(corrupt) == input);
  // Simulate failure on the second target: no success receipt; first target is
  // intentionally left as an orphan for future intent reconciliation.
  files.Put("shard-1", "partial-1", input);
  failed = false;
  try {
    io.Write("partial", input, Protection::Replicas(3));
  } catch (const std::runtime_error&) {
    failed = true;
  }
  Require(failed);
  Require(std::filesystem::exists(disks[0].path + "/partial-0"));
}
void TestVolume(const std::string& root) {
  std::vector<Disk> disks;
  for (int i = 0; i < 6; ++i) disks.push_back({"v-" + std::to_string(i), root + "/volume-disks/" + std::to_string(i)});
  const std::string metadata = root + "/volume-meta";
  std::vector<uint8_t> first(4 * 4096, 12), overwrite(4096, 34);
  {
    LocalChunkVolume volume(metadata, disks, 8 * 4096);
    Require(volume.Generation() == 0);
    Require(volume.Read(0, 4096) == std::vector<uint8_t>(4096, 0));
    Require(volume.Write(0, first, Protection::Ec(4, 2), 0) == 1);
    Require(volume.Write(4096, overwrite, Protection::Replicas(3), 1) == 2);
    bool conflict = false;
    try {
      volume.Write(0, overwrite, Protection::Replicas(3), 1);
    } catch (const std::runtime_error&) {
      conflict = true;
    }
    Require(conflict);
    bool locked = false;
    try {
      LocalChunkVolume other(metadata, disks, 8 * 4096);
    } catch (const std::runtime_error&) {
      locked = true;
    }
    Require(locked);
  }
  std::copy(overwrite.begin(), overwrite.end(), first.begin() + 4096);
  {
    LocalChunkVolume volume(metadata, disks, 8 * 4096);
    Require(volume.Generation() == 2);
    Require(volume.Read(0, first.size()) == first);
  }
  const LocalCrashPoint points[] = {LocalCrashPoint::kAfterFragments, LocalCrashPoint::kAfterRename};
  for (LocalCrashPoint point : points) {
    const pid_t child = fork();
    Require(child >= 0);
    if (child == 0) {
      LocalChunkVolume volume(metadata, disks, 8 * 4096);
      volume.Write(0, overwrite, Protection::Replicas(3), 2, point);
      _exit(99);
    }
    int status;
    Require(waitpid(child, &status, 0) == child);
    Require(WIFEXITED(status) && WEXITSTATUS(status) == 86);
    LocalChunkVolume volume(metadata, disks, 8 * 4096);
    if (point == LocalCrashPoint::kAfterFragments) {
      Require(volume.Generation() == 2);
      Require(volume.Read(0, first.size()) == first);
    } else {
      Require(volume.Generation() == 3);
      std::copy(overwrite.begin(), overwrite.end(), first.begin());
      Require(volume.Read(0, first.size()) == first);
    }
  }
}
int EmitParityVectors() {
  const Protection policies[] = {Protection::Ec(2, 1), Protection::Ec(4, 2), Protection::Ec(8, 3)};
  static const char hex[] = "0123456789abcdef";
  for (const auto& policy : policies) {
    std::vector<uint8_t> input(3 * 4096);
    for (size_t i = 0; i < input.size(); ++i) input[i] = static_cast<uint8_t>((i * 73 + i / 4096) % 251);
    auto shards = EncodeReferenceEc(policy, input);
    for (size_t row = policy.data; row < shards.size(); ++row) {
      for (uint8_t b : shards[row].bytes) std::cout << hex[b >> 4] << hex[b & 15];
      std::cout << '\n';
    }
  }
  return 0;
}
int main(int argc, char** argv) {
  if (argc == 2 && std::string(argv[1]) == "--parity-vectors") return EmitParityVectors();
  auto path = (std::filesystem::temp_directory_path() / "kyte-v2-test-XXXXXX").string();
  if (!mkdtemp(path.data())) return 2;
  try {
    TestPolicy();
    TestEc();
    TestLocal(path);
    TestProtectedIo(path);
    TestVolume(path);
    std::filesystem::remove_all(path);
    std::cout << "policy, EC erasure recovery and local fragment persistence tests passed\n";
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    std::filesystem::remove_all(path);
    return 1;
  }
}
