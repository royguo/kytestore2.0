#pragma once
// Test/chaos builds only. Ordinary production builds have no lookup, branch,
// allocation, counter or random-number cost at an injection point.
#ifdef KYTE_ENABLE_FAULT_INJECTION
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include "kytestore/client/result.h"
namespace kytestore::fault {
struct Rule {
  std::string site;                            // Injection point name or identifier.
  uint32_t probability_ppm = 0;                // Trigger probability in parts per million.
  uint64_t skip = 0;                           // Initial matching calls to skip.
  uint64_t max_hits = UINT64_MAX;              // Maximum allowed triggers.
  client::Code code = client::Code::kIoError;  // Error returned when injecting a failure.
  uint64_t delay_us = 0;                       // Test-only cooperative delay, <= 1 second.
  std::function<void()> before_delay = {};     // Optional fiber barrier, invoked outside the registry lock.
};
struct Stats {
  std::string site;    // Injection point being measured.
  uint64_t calls = 0;  // Visits to this injection point.
  uint64_t hits = 0;   // Times the configured fault fired.
};
// Configure/Reset are safe between requests; one mutex orders concurrent hits.
// Reproduction requires the same per-site call ordering (record seed + trace).
void Configure(uint64_t seed, const std::vector<Rule>& rules);
void Reset();
// The chaos controller arms a preconfigured plan after preparing its oracle.
void Enable(bool enabled) noexcept;
bool Inject(const char* site, client::Code& code);
uint64_t Delay(const char* site);
std::vector<Stats> Snapshot();
}  // namespace kytestore::fault
#define KYTE_FAULT_DELAY(site, sleep)                   \
  do {                                                  \
    const auto delay = ::kytestore::fault::Delay(site); \
    if (delay) sleep(delay);                            \
  } while (false)
#define KYTE_FAULT_IO_RESULT(site, before_io)                                                  \
  do {                                                                                         \
    ::kytestore::client::Code fault_code;                                                      \
    if (::kytestore::fault::Inject(site, fault_code)) {                                        \
      ::kytestore::client::Result failure{fault_code, std::string("fault injected: ") + site}; \
      failure.data_io_not_started = before_io;                                                 \
      return failure;                                                                          \
    }                                                                                          \
  } while (false)
#define KYTE_FAULT_RETURN(site) KYTE_FAULT_IO_RESULT(site, false)
#define KYTE_FAULT_BEFORE_IO(site) KYTE_FAULT_IO_RESULT(site, true)
#else
#define KYTE_FAULT_DELAY(site, sleep) \
  do {                                \
  } while (false)
#define KYTE_FAULT_RETURN(site) \
  do {                          \
  } while (false)
#define KYTE_FAULT_BEFORE_IO(site) \
  do {                             \
  } while (false)
#endif
