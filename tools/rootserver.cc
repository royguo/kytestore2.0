#include "rootserver/rootserver.h"

#include <pthread.h>

#include <csignal>
#include <cstdlib>
#include <iostream>

#include "common/system_util.h"

int main(int argc, char** argv) {
  using namespace kyte;
  const std::string_view command = argc > 1 ? argv[1] : "";
  if (command == "--help" || command.empty()) {
    std::cout << "Usage: kytestore_rootserver schema {apply|check} | serve [--listen=IPv4] [--port=N] "
                 "[--workers=N] [--disk-admin-token-file=PATH]\nBoth commands require --cluster-id=N or "
                 "KYTE_RS_CLUSTER_ID.\n";
    return command.empty() ? 2 : 0;
  }
  v2::RootServerOptions options;
  if (const auto* path = std::getenv("KYTE_RS_DISK_ADMIN_TOKEN_FILE")) options.disk_admin_token_file = path;
  auto status = metastore::MetaStoreOptions::FromEnvironment(options.metastore);
  if (!status.ok()) {
    std::cerr << status.message << '\n';
    return 2;
  }
  if (command != "serve" && (command != "schema" || argc < 3)) return 2;
  if (const auto* id = std::getenv("KYTE_RS_CLUSTER_ID");
      id && !kytestore::SystemUtil::ParseUnsigned(id, options.cluster_id)) {
    std::cerr << "invalid KYTE_RS_CLUSTER_ID\n";
    return 2;
  }
  for (int i = (command == "schema" ? 3 : 2); i < argc; ++i) {
    std::string_view arg = argv[i];
    uint64_t n = 0;
    if (arg.starts_with("--cluster-id=") && kytestore::SystemUtil::ParseUnsigned(arg.substr(13), n) && n)
      options.cluster_id = n;
    else if (command == "schema") {
      std::cerr << "invalid schema option\n";
      return 2;
    } else if (arg.starts_with("--listen="))
      options.listen_address = arg.substr(9);
    else if (arg.starts_with("--disk-admin-token-file="))
      options.disk_admin_token_file = arg.substr(std::string_view("--disk-admin-token-file=").size());
    else if (arg.starts_with("--port=") && kytestore::SystemUtil::ParseUnsigned(arg.substr(7), n) && n <= UINT16_MAX)
      options.port = n;
    else if (arg.starts_with("--workers=") && kytestore::SystemUtil::ParseUnsigned(arg.substr(10), n) &&
             n <= options.kMaxWorkers)
      options.workers = n;
    else {
      std::cerr << "invalid RootServer option\n";
      return 2;
    }
  }
  if (command == "schema") {
    std::string_view action = argv[2];
    if (action != "apply" && action != "check") return 2;
    std::unique_ptr<root::RootStore> store;
    status = root::RootStore::Open(options.metastore, options.cluster_id, store);
    if (status.ok())
      status = store->Schema(action == "apply" ? root::RootStore::SchemaAction::Apply
                                               : root::RootStore::SchemaAction::Check);
    if (!status.ok()) std::cerr << kytestore::client::CodeName(status.code) << " " << status.message << '\n';
    return status.ok() ? 0 : 1;
  }
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  if (pthread_sigmask(SIG_BLOCK, &signals, nullptr) != 0) return 1;
  v2::RootServer server;
  auto result = server.Initialize(options);
  if (result.ok()) result = server.Start();
  if (!result.ok()) {
    std::cerr << result.message << '\n';
    return 1;
  }
  std::cout << "listening " << options.listen_address << ' ' << server.port() << std::endl;
  int received = 0;
  const int wait_error = sigwait(&signals, &received);
  server.Close();
  return wait_error ? 1 : 0;
}
