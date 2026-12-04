#include "kytestore/fault_injection.h"
#ifdef KYTE_ENABLE_FAULT_INJECTION
#include <atomic>
#include <map>
#include <mutex>
#include <stdexcept>

#include "kytestore/log.h"
#include "kytestore/splitmix64.h"
namespace kytestore::fault {
class FaultRegistry {
 public:
  struct State {
    Rule rule;        // Active injection rule.
    Stats stats;      // Visit and trigger counts.
    uint64_t random;  // Per-rule deterministic random state.
  };
  inline static std::mutex mutex;
  inline static std::atomic<bool> enabled{true};
  inline static std::map<std::string, State, std::less<>> states;
  static uint64_t Hash(const std::string& site) {
    uint64_t h = 14695981039346656037ULL;
    for (unsigned char c : site) {
      h ^= c;
      h *= 1099511628211ULL;
    }
    return h;
  }
  static void Configure(uint64_t seed, const std::vector<Rule>& rules) {
    std::map<std::string, State, std::less<>> next;
    for (const auto& r : rules) {
      if (r.site.empty() || r.probability_ppm > 1000000 || r.delay_us > 1000000 || r.code == client::Code::kOk ||
          !client::IsValidCode(static_cast<uint64_t>(r.code)) ||
          !next.emplace(r.site, State{r, {r.site, 0, 0}, SplitMix64::Mix(seed ^ Hash(r.site))}).second)
        throw std::invalid_argument("invalid or duplicate fault rule");
    }
    std::lock_guard lock(mutex);
    states.swap(next);
  }
  static void Reset() {
    std::lock_guard lock(mutex);
    states.clear();
  }
  static bool Inject(const char* site, client::Code& code, uint64_t& delay,
                     std::function<void()>* before_delay = nullptr) {
    if (!enabled.load(std::memory_order_relaxed)) return false;
    std::lock_guard lock(mutex);
    auto it = states.find(site);
    if (it == states.end()) return false;
    auto& s = it->second;
    const auto call = ++s.stats.calls;
    s.random += SplitMix64::kIncrement;
    if (call <= s.rule.skip || s.stats.hits >= s.rule.max_hits ||
        SplitMix64::Mix(s.random) % 1000000 >= s.rule.probability_ppm)
      return false;
    ++s.stats.hits;
    code = s.rule.code;
    delay = s.rule.delay_us;
    if (before_delay) *before_delay = s.rule.before_delay;
    LOG(WARNING, "fault_hit site=%s call=%llu hit=%llu code=%u delay_us=%llu", site, (unsigned long long)call,
        (unsigned long long)s.stats.hits, unsigned(code), (unsigned long long)delay);
    return true;
  }
  static std::vector<Stats> Snapshot() {
    std::lock_guard lock(mutex);
    std::vector<Stats> result;
    for (const auto& [name, s] : states) result.push_back(s.stats);
    return result;
  }
};
void Configure(uint64_t seed, const std::vector<Rule>& rules) { FaultRegistry::Configure(seed, rules); }
void Reset() { FaultRegistry::Reset(); }
void Enable(bool enabled) noexcept { FaultRegistry::enabled.store(enabled, std::memory_order_relaxed); }
bool Inject(const char* site, client::Code& code) {
  uint64_t delay = 0;
  return FaultRegistry::Inject(site, code, delay);
}
uint64_t Delay(const char* site) {
  uint64_t delay = 0;
  client::Code code;
  std::function<void()> before_delay;
  FaultRegistry::Inject(site, code, delay, &before_delay);
  if (before_delay) before_delay();
  return delay;
}
std::vector<Stats> Snapshot() { return FaultRegistry::Snapshot(); }
}  // namespace kytestore::fault
#endif
