#include "kyte/root/store.h"
#ifdef KYTE_ROOT_MYSQL
#include "mysql/store.h"
#endif

namespace kyte::root {
Result RootStore::Open(const metastore::MetaStoreOptions& options, std::unique_ptr<RootStore>& out) {
  auto status = options.Validate();
  if (!status.ok()) return status;
#ifdef KYTE_ROOT_MYSQL
  out = std::make_unique<MysqlRootStore>(options);
  return {};
#else
  (void)out;
  return {Code::kUnsupported, "RootServer requires the MySQL backend (KYTE_ENABLE_MYSQL=ON)"};
#endif
}
}  // namespace kyte::root
