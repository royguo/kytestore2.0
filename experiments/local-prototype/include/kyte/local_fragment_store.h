#pragma once
#include <thread>

#include "kyte/contracts.h"
namespace kyte::v2 {
// Single-owner-thread, immutable-fragment local persistence prototype.
// No networking, coroutine scheduler, EC coding, or distributed publication.
class LocalFragmentStore {
 public:
  explicit LocalFragmentStore(std::vector<Disk> disks);
  FragmentRef Put(const std::string& disk_id, const std::string& fragment_id, const std::vector<uint8_t>& bytes);
  std::vector<uint8_t> Read(const FragmentRef& ref);
  void Remove(const FragmentRef& ref);

 private:
  void CheckThread() const;
  std::string Path(const std::string& disk_id, const std::string& fragment_id) const;
  std::vector<Disk> disks_;
  std::thread::id owner_;
};
}  // namespace kyte::v2
