#include "sql_transactions.h"

#include <barrier>
#include <thread>

#include "metaserver_fixture.h"

namespace kytestore::tests {
using namespace meta_fixture;
void TransactionContract(SqlMetadataStore& first, SqlMetadataStore& second, const Call& call) {
  const StoreKey preserved{Table::Sequence, 0, 0, "preserved"}, tentative{Table::Sequence, 0, 0, "tentative"},
      terminal{Table::Sequence, 0, 0, "terminal"};
  Ok(first.Run(call, true, [&](Transaction& tx) -> Status {
    tx.Put(preserved, uint64_t(42));
    return {};
  }));
  Ok(first.Run(call, true, [&](Transaction& tx) -> Status {
    auto* stable = tx.Get<uint64_t>(preserved);
    tx.Put(tentative, uint64_t(9));
    assert(*tx.Get<uint64_t>(tentative) == 9);
    tx.DiscardWrites();
    assert(stable && *stable == 42 && !tx.Find(tentative));
    tx.Put(terminal, uint64_t(1));
    return {};
  }));
  auto failed = first.Run(call, true, [&](Transaction& tx) -> Status {
    tx.Erase(terminal);
    tx.Put(tentative, uint64_t(10));
    return {KYTESTORE_UNAVAILABLE, "cancel transaction"};
  });
  assert(failed.code == KYTESTORE_UNAVAILABLE);
  Ok(second.Run(call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Find(tentative) && *tx.Get<uint64_t>(terminal) == 1 && *tx.Get<uint64_t>(preserved) == 42);
    return {};
  }));

  // The rows differ, but both transactions depend on the same empty indexed range.
  // With snapshot isolation alone both claims could commit.
  std::barrier both_read(2);
  std::array<Status, 2> outcomes;
  auto contend = [&](SqlMetadataStore& store, unsigned i) {
    unsigned invoked = 0;
    outcomes[i] = store.Run(call, true, [&](Transaction& tx) -> Status {
      ++invoked;
      assert(tx.Range({Table::Mapping, 867}, {Table::Mapping, 867, UINT64_MAX}, 10).empty());
      both_read.arrive_and_wait();
      tx.Put({Table::Mapping, 867, i + 1}, uint64_t(15));
      return {};
    });
    assert(invoked == 1);
  };
  std::thread left(contend, std::ref(first), 0), right(contend, std::ref(second), 1);
  left.join();
  right.join();
  assert((outcomes[0].ok() && outcomes[1].code == KYTESTORE_BUSY) ||
         (outcomes[1].ok() && outcomes[0].code == KYTESTORE_BUSY));
  Ok(second.Run(call, false, [](Transaction& tx) -> Status {
    assert(tx.Range({Table::Mapping, 867}, {Table::Mapping, 867, UINT64_MAX}, 10).size() == 1);
    return {};
  }));
}
}  // namespace kytestore::tests
