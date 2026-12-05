#include "rootserver/rootserver.h"

#include <pthread.h>

#include <csignal>
#include <cstdlib>
#include <iostream>

#include "common/system_util.h"
#include "server_arguments.h"
#include "version.h"

int main(int argc, char** argv) {
  if (kytestore::tools::PrintVersion(argc, argv, "kytestore_rootserver")) return 0;
  using namespace kyte;
  if (argc == 2 && std::string_view(argv[1]) == "--help") {
    std::cout << "Usage: kytestore_rootserver [serve | schema {apply|check}] [--config FILE.yml] "
                 "[--cluster-id=N] [--listen=IPv4] [--port=N] [--workers=N] [--disk-admin-token-file=PATH] "
                 "[--metastore-OP=value]\n"
                 "Optional Consul publication: --discovery-consul-url=HTTP_ORIGIN --discovery-service-name=NAME "
                 "[--advertise-address=IPv4] [--discovery-refresh-seconds=N] [--discovery-token-file=PATH] "
                 "[--discovery-ca-file=PATH]\n";
    return 0;
  }
  kytestore::tools::ServerArguments args;
  auto status = args.Parse("rootserver", argc, argv);
  if (!status.ok()) {
    std::cerr << status.message << '\n';
    return 2;
  }
  const auto command = args.command;
  if (command != "serve" && command != "schema") return 2;
  v2::RootServerOptions options;
  if (const auto path = args.settings.Find("disk-admin-token-file", "KYTE_RS_DISK_ADMIN_TOKEN_FILE"))
    options.disk_admin_token_file = *path;
  const auto id = args.settings.Find("cluster-id", "KYTE_RS_CLUSTER_ID");
  if (!id || !kytestore::SystemUtil::ParseUnsigned(*id, options.cluster_id) || !options.cluster_id) {
    std::cerr << "RootServer requires a nonzero cluster-id\n";
    return 2;
  }
  auto& discovery = options.discovery;
  for (const auto& [key, value] : args.Options()) {
    uint64_t n;
    if (key == "cluster-id" || key == "disk-admin-token-file" || key.starts_with("metastore-")) continue;
    if (key == "listen")
      options.listen_address = value;
    else if (key == "advertise-address")
      discovery.advertise_address = value;
    else if (key == "discovery-consul-url")
      discovery.url = value;
    else if (key == "discovery-service-name")
      discovery.service_name = value;
    else if (key == "discovery-token-file")
      discovery.token_file = value;
    else if (key == "discovery-ca-file")
      discovery.ca_file = value;
    else if (key == "port" && kytestore::SystemUtil::ParseUnsigned(value, n) && n <= UINT16_MAX)
      options.port = n;
    else if (key == "workers" && kytestore::SystemUtil::ParseUnsigned(value, n) && n && n <= options.kMaxWorkers)
      options.workers = n;
    else if (key == "discovery-refresh-seconds" && kytestore::SystemUtil::ParseUnsigned(value, n) && n && n <= 86400)
      discovery.refresh_seconds = n;
    else {
      std::cerr << "invalid RootServer option: " << key << '\n';
      return 2;
    }
  }
  status = metastore::MetaStoreOptions::FromSettings(args.settings, options.metastore);
  if (!status.ok()) {
    std::cerr << status.message << '\n';
    return 2;
  }
  if (command == "schema") {
    const auto action = args.action;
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
