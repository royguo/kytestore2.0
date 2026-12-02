#include "kytestore/fault_injection.h"

#include <cassert>
#include <stdexcept>
#include <thread>
namespace kytestore::tests::fault_injection {
int Entry(int, char**) {
  using namespace kytestore::fault;
  using client::Code;
  Code code = Code::kOk;
  Reset();
  assert(!Inject("absent", code) && Snapshot().empty());
  for (const Rule rule :
       std::vector<Rule>{{"", 1}, {"x", 1000001}, {"x", 1, 0, 1, Code::kOk}, {"x", 1, 0, 1, static_cast<Code>(999)}}) {
    bool thrown = false;
    try {
      Configure(1, {rule});
    } catch (const std::invalid_argument&) {
      thrown = true;
    }
    assert(thrown);
  }
  bool thrown = false;
  try {
    Configure(1, {{"x", 1}, {"x", 1}});
  } catch (const std::invalid_argument&) {
    thrown = true;
  }
  assert(thrown);
  Configure(9, {{"x", 1000000, 2, 1, Code::kIoTimeout}, {"never", 0}});
  assert(!Inject("x", code) && !Inject("x", code) && Inject("x", code) && code == Code::kIoTimeout &&
         !Inject("x", code));
  assert(!Inject("never", code));
  std::vector<bool> first;
  for (int trial = 0; trial < 2; ++trial) {
    Configure(456, {{"random", 320000}});
    for (unsigned i = 0; i < 1000; ++i) {
      auto hit = Inject("random", code);
      if (!trial)
        first.push_back(hit);
      else
        assert(first[i] == hit);
    }
    const auto s = Snapshot();
    assert(s[0].calls == 1000 && s[0].hits > 200 && s[0].hits < 440);
  }
  Configure(9, {{"concurrent", 1000000, 0, 100}});
  std::vector<std::thread> workers;
  for (int i = 0; i < 8; ++i)
    workers.emplace_back([] {
      Code c;
      for (int n = 0; n < 1000; ++n) Inject("concurrent", c);
    });
  for (auto& t : workers) t.join();
  auto stats = Snapshot();
  assert(stats[0].calls == 8000 && stats[0].hits == 100);
  Rule delayed{"observed", 1000000, 0, 1, Code::kIoError, 17};
  unsigned observed = 0;
  delayed.before_delay = [&] {
    assert(Snapshot().front().hits == 1);
    ++observed;
  };
  Configure(1, {delayed});
  assert(Delay("observed") == 17 && Delay("observed") == 0 && observed == 1);
  Reset();
  return 0;
}
}  // namespace kytestore::tests::fault_injection
