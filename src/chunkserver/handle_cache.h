#pragma once
#include <algorithm>
#include <cassert>
#include <map>
#include <utility>

#include "chunkserver/chunk_result.h"
#include "common/memory_budget.h"

namespace kyte::v2::local {
struct HandleCacheMetrics {
  uint64_t resident = 0;         // Handles currently cached.
  uint64_t capacity = 0;         // Configured handle capacity.
  uint64_t estimated_bytes = 0;  // Estimated backend heap charged to the process by resident or opening handles.
  uint64_t byte_limit = 0;       // Byte ceiling for those charges, zero for a descriptor-only cache.
  uint64_t pinned = 0;           // Handles pinned by active operations.
  uint64_t peak = 0;             // Maximum resident handles.
  uint64_t hits = 0;             // Cache hits.
  uint64_t misses = 0;           // Cache misses.
  uint64_t evictions = 0;        // Handles evicted.
  uint64_t busy = 0;             // Admissions rejected while handles were busy.
  uint64_t close_errors = 0;     // Backend close failures.
};
// Owner-coroutine cache. Backends serialize setup for the same ID across yields.
// Hot pins do not lock. An intrusive idle LRU needs no allocation on release.
template <class Handle, Handle Invalid, class Key = uint64_t>
class HandleCache {
  struct Entry {
    Key id;                     // Key of this cached object.
    Handle handle = Invalid;    // Backend handle owned by this entry.
    size_t pins = 0;            // Number of users protecting it from eviction.
    size_t external_bytes = 0;  // Non-C++ backend allocation estimate held until this handle is closed.
    bool closing = false;       // Close has started for this entry.
    Entry* previous = nullptr;  // Previous entry in the recency list.
    Entry* next = nullptr;      // Next entry in the recency list.
  };

 public:
  class Pin {
   public:
    Pin() = default;
    Pin(const Pin&) = delete;
    Pin& operator=(const Pin&) = delete;
    Pin(Pin&& other) noexcept
        : cache_(std::exchange(other.cache_, nullptr)), entry_(std::exchange(other.entry_, nullptr)) {}
    ~Pin() { Reset(); }
    Handle get() const { return entry_ ? entry_->handle : Invalid; }
    void Set(Handle handle) {
      assert(entry_ && entry_->handle == Invalid);
      entry_->handle = handle;
    }
    void Reset() {
      if (!entry_) return;
      if (!--entry_->pins) {
        --cache_->metrics_.pinned;
        if (entry_->handle == Invalid) {
          cache_->ReleaseBytes(entry_->external_bytes);
          cache_->entries_.erase(entry_->id);
        } else {
          cache_->Link(entry_);
        }
      }
      entry_ = nullptr;
      cache_ = nullptr;
    }

   private:
    friend class HandleCache;
    HandleCache* cache_ = nullptr;
    Entry* entry_ = nullptr;
  };
  explicit HandleCache(size_t limit) : limit_(limit) {}
  ~HandleCache() { ReleaseBytes(metrics_.estimated_bytes); }
  HandleCache(const HandleCache&) = delete;
  HandleCache& operator=(const HandleCache&) = delete;
  size_t limit() const { return limit_; }
  void SetLimit(size_t limit, size_t byte_limit = 0) {
    assert(entries_.empty());
    limit_ = limit;
    metrics_.byte_limit = byte_limit;
  }
  bool empty() const { return entries_.empty(); }
  void Hit() { ++metrics_.hits; }
  void Miss() { ++metrics_.misses; }
  bool TryPin(Key id, Pin& pin) {
    assert(!pin.entry_);
    auto it = entries_.find(id);
    if (it == entries_.end() || it->second.closing || it->second.handle == Invalid) return false;
    auto& entry = it->second;
    if (!entry.pins++) {
      Unlink(&entry);
      ++metrics_.pinned;
    }
    pin.cache_ = this;
    pin.entry_ = &entry;
    return true;
  }
  // Charge and pin the placeholder before the backend can yield to another open. An unfilled pin
  // rolls back both the slot and the charge. The C++ map node is accounted for by operator new.
  template <class Close>
  Result Reserve(Key id, Pin& pin, Close close, size_t bytes = 0) {
    assert(!pin.entry_);
    auto result = Admit(nullptr, bytes, close);
    if (!result.ok()) return result;
    try {
      auto [it, inserted] = entries_.try_emplace(id, Entry{id});
      assert(inserted);
      auto& entry = it->second;
      entry.external_bytes = bytes;
      entry.pins = 1;
      pin.cache_ = this;
      pin.entry_ = &entry;
      ++metrics_.pinned;
      metrics_.peak = std::max<uint64_t>(metrics_.peak, entries_.size());
      return {};
    } catch (...) {
      ReleaseBytes(bytes);
      throw;
    }
  }
  // Reserve the larger mapping before resizing a pinned blob. A failed device resize can leave
  // transient geometry in memory, so retain the charge until close even if the resize reports failure.
  template <class Close>
  Result Grow(Pin& pin, size_t bytes, Close close) {
    assert(pin.cache_ == this && pin.get() != Invalid);
    if (bytes <= pin.entry_->external_bytes) return {};
    auto result = Admit(pin.entry_, bytes, close);
    if (result.ok()) pin.entry_->external_bytes = std::max(bytes, pin.entry_->external_bytes);
    return result;
  }
  template <class Close>
  Result Erase(Key id, Close close) {
    auto it = entries_.find(id);
    if (it == entries_.end()) return {};
    auto& entry = it->second;
    if (entry.pins || entry.closing) {
      ++metrics_.busy;
      return {Code::kBusy, "storage handle is in use"};
    }
    Unlink(&entry);
    entry.closing = true;
    Result result;
    try {
      result = close(id, entry.handle);
    } catch (...) {
      entry.closing = false;
      Link(&entry);
      ++metrics_.close_errors;
      throw;
    }
    if (!result.ok()) {
      entry.closing = false;
      Link(&entry);
      ++metrics_.close_errors;
      return result;
    }
    ReleaseBytes(entry.external_bytes);
    entries_.erase(it);
    return {};
  }
  template <class Close>
  Result CloseAll(Close close) {
    while (!entries_.empty()) {
      auto r = Erase(entries_.begin()->first, close);
      if (!r.ok()) return r;
    }
    return {};
  }
  HandleCacheMetrics metrics() const {
    auto result = metrics_;
    result.resident = entries_.size();
    result.capacity = limit_;
    return result;
  }

 private:
  template <class Close>
  Result Admit(const Entry* existing, size_t bytes, Close& close) {
    if (bytes > metrics_.byte_limit) return {Code::kOutOfMemory, "handle exceeds the SPDK handle cache budget"};
    for (;;) {
      const size_t charged = existing ? existing->external_bytes : 0;
      const size_t delta = bytes > charged ? bytes - charged : 0;
      const bool room =
          (existing || entries_.size() < limit_) && delta <= metrics_.byte_limit - metrics_.estimated_bytes;
      if (room && (!delta || kytestore::memory::TryCharge(delta, kytestore::memory::MemoryKind::External))) {
        metrics_.estimated_bytes += delta;
        return {};
      }
      if (!last_) {
        if (room) return {Code::kOutOfMemory, {}};
        ++metrics_.busy;
        return {Code::kBusy, "all storage handles are pinned; retry later"};
      }
      auto result = Erase(last_->id, close);
      if (!result.ok()) return result;
      ++metrics_.evictions;
      // Closing a victim may yield. Recheck both limits and the target's charge on this owner.
    }
  }
  void ReleaseBytes(size_t bytes) {
    if (!bytes) return;
    kytestore::memory::ReleaseCharge(bytes, kytestore::memory::MemoryKind::External);
    metrics_.estimated_bytes -= bytes;
  }
  void Unlink(Entry* e) {
    if (e->previous)
      e->previous->next = e->next;
    else
      first_ = e->next;
    if (e->next)
      e->next->previous = e->previous;
    else
      last_ = e->previous;
    e->previous = e->next = nullptr;
  }
  void Link(Entry* e) {
    e->next = first_;
    e->previous = nullptr;
    if (first_)
      first_->previous = e;
    else
      last_ = e;
    first_ = e;
  }
  size_t limit_;
  std::map<Key, Entry> entries_;
  Entry* first_ = nullptr;
  Entry* last_ = nullptr;
  HandleCacheMetrics metrics_;
};
}  // namespace kyte::v2::local
