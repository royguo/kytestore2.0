#include <fstream>
#include <iostream>

#include "../../src/metaserver/blob_rpc.h"
#include "../arguments.h"
#include "kyte/root/client.h"

namespace kytestore::tools {
static constexpr std::string_view kUsage = R"(admin_tool COMMAND [--rs HOST:PORT,...] [options]
  topology                         Discover MS endpoints and stream all live disk pages.
  disks [--after DISK] [--limit N] Read one page of disk leases and placement eligibility.
  metrics --endpoint HOST:PORT     Read OpenMetrics from one registered MS.
  logs --file PATH [--bytes N]     Show the tail of a local service log (up to 1 MiB).
)";
static void Tail(const Arguments& args) {
  args.Only({"--file", "--bytes"});
  const auto bytes = args.Number<unsigned>("--bytes", 65536);
  if (!bytes || bytes > (1U << 20)) throw std::invalid_argument("expected --bytes in 1..1048576");
  std::ifstream file(std::string(args.Required("--file")), std::ios::binary | std::ios::ate);
  if (!file || file.tellg() < 0) throw std::runtime_error("cannot open or seek the log");
  auto n = std::min<std::streamoff>(file.tellg(), bytes);
  file.seekg(-n, std::ios::end);
  std::string tail(static_cast<size_t>(n), '\0');
  if (!file.read(tail.data(), n)) throw std::runtime_error("log changed while reading");
  std::cout << tail;
}
static void Check(const auto& s) {
  if (!s.ok())
    throw std::runtime_error(std::string(kytestore_status_label(static_cast<kytestore_status_t>(s.code))) + " " +
                             s.message);
}
static int Run(std::string_view cmd, const Arguments& args) {
  using namespace kyte::root;
  if (cmd == "logs") {
    Tail(args);
    return 0;
  }
  if (cmd == "topology")
    args.Only({});
  else if (cmd == "disks")
    args.Only({"--limit", "--after"});
  else if (cmd == "metrics")
    args.Only({"--endpoint"});
  else
    throw std::invalid_argument("unknown command");
  std::vector<ChunkServerEndpoint> seeds;
  if (!MembershipPolicy::ParseEndpoints(args.Roots(), seeds).ok())
    throw std::invalid_argument("invalid RootServer seeds");
  RootServerClient root(seeds);
  if (cmd != "disks") {
    ServiceDirectory view;
    Check(root.Discover(view));
    if (cmd == "metrics") {
      std::vector<ChunkServerEndpoint> target;
      if (!MembershipPolicy::ParseEndpoints(args.Required("--endpoint"), target).ok() || target.size() != 1)
        throw std::invalid_argument("expected one MS endpoint");
      const auto& ep = target.front();
      if (std::none_of(view.metaservers.begin(), view.metaservers.end(),
                       [&](const auto& x) { return x.ip == ep.ip && x.port == ep.port; }))
        throw std::runtime_error("MS endpoint is absent from the live directory");
      std::string output;
      Check(kyte::meta::BlobRpc::ReadWorkMetrics(view.namespace_id, ep, output));
      std::cout << output;
      return 0;
    }
    std::cout << "namespace_id=" << view.namespace_id << '\n';
    for (const auto& s : seeds) std::cout << "rs_seed=" << s.ip << ':' << s.port << '\n';
    for (const auto& m : view.metaservers) std::cout << "ms=" << m.ip << ':' << m.port << '\n';
  }
  DiskPage page{std::string(args.Get("--after")), args.Number<uint64_t>("--limit", DiskPage::kDefaultEntries)};
  if (!MembershipPolicy::Validate(page).ok()) throw std::invalid_argument("invalid disk cursor or limit");
  for (;;) {
    std::vector<LiveDisk> disks;
    Check(root.ListDisks(page, disks));
    for (const auto& d : disks)
      std::cout << "disk=" << d.disk_id << " node=" << d.node_id << " cs=" << d.endpoint.ip << ':' << d.endpoint.port
                << " session=" << d.session << " placement=" << unsigned(d.accepts_new_groups)
                << " lease_us=" << d.remaining_lease_us << '\n';
    if (disks.size() < page.limit) break;
    if (disks.back().disk_id <= page.after_disk_id) throw std::runtime_error("nonadvancing disk cursor");
    page.after_disk_id = disks.back().disk_id;
    if (cmd == "disks") {
      std::cout << "after=" << page.after_disk_id << '\n';
      break;
    }
  }
  return 0;
}
}  // namespace kytestore::tools
int main(int argc, char** argv) try {
  using namespace kytestore::tools;
  if (argc < 2 || std::string_view(argv[1]) == "--help") {
    std::cout << kUsage;
    return argc < 2 ? 2 : 0;
  }
  return Run(argv[1], Arguments(argc, argv));
} catch (const std::invalid_argument& e) {
  std::cerr << e.what() << '\n';
  return 2;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
