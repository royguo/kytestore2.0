#pragma once
#include <algorithm>
#include <cassert>
#include <map>
#include <utility>

#include "chunkserver/chunk_result.h"

namespace kyte::v2::local {
struct HandleCacheMetrics {
  uint64_t resident = 0;      // Handles currently cached.
  uint64_t capacity = 0;      // Configured handle capacity.
  uint64_t pinned = 0;        // Handles pinned by active operations.
  uint64_t peak = 0;          // Maximum resident handles.
  uint64_t hits = 0;          // Cache hits.
  uint64_t misses = 0;        // Cache misses.
  uint64_t evictions = 0;     // Handles evicted.
  uint64_t busy = 0;          // Admissions rejected while handles were busy.
  uint64_t close_errors = 0;  // Backend close failures.
};
// Owner-coroutine cache. Backends serialize setup for the same ID across yields.
// Hot pins do not lock. An intrusive idle LRU needs no allocation on release.
template <class Handle, Handle Invalid, class Key = uint64_t>
class HandleCache {
  struct Entry {
    Key id;                     // Key of this cached object.
    Handle handle = Invalid;    // Backend handle owned by this entry.
    size_t pins = 0;            // Number of users protecting it from eviction.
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
        if (entry_->handle == Invalid)
          cache_->entries_.erase(entry_->id);
        else
          cache_->Link(entry_);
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
  HandleCache(const HandleCache&) = delete;
  HandleCache& operator=(const HandleCache&) = delete;
  size_t limit() const { return limit_; }
  void SetLimit(size_t limit) {
    assert(entries_.empty());
    limit_ = limit;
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
  // Called directly after MakeRoom while the backend owns this ID. Allocates
  // before the physical open/create; an unfilled Pin removes its placeholder.
  void Prepare(Key id, Pin& pin) {
    assert(!pin.entry_ && entries_.size() < limit_);
    auto [it, inserted] = entries_.try_emplace(id, Entry{id});
    assert(inserted);
    auto& entry = it->second;
    entry.pins = 1;
    pin.cache_ = this;
    pin.entry_ = &entry;
    ++metrics_.pinned;
    metrics_.peak = std::max<uint64_t>(metrics_.peak, entries_.size());
  }
  template <class Close>
  Result MakeRoom(Close close) {
    if (entries_.size() < limit_) return {};
    if (!last_) {
      ++metrics_.busy;
      return {Code::kBusy, "all storage handles are pinned; retry later"};
    }
    auto result = Erase(last_->id, close);
    if (result.ok()) ++metrics_.evictions;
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
