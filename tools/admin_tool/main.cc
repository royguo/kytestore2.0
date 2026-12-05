#include <chrono>
#include <fstream>
#include <iostream>
#include <thread>

#include "../../src/metaserver/blob_rpc.h"
#include "../arguments.h"
#include "client/root_client.h"

namespace kytestore::tools {
static constexpr std::string_view kUsage = R"(admin_tool COMMAND [--rs HOST:PORT,...] [options]
  topology                         Discover MS endpoints and stream all live disk pages.
  disks [--after DISK] [--limit N] [--restricted 1]  Page through live disks or persistent restrictions.
  disk-policy --disk ID (--ip IP | --node ID) [--mode active|no-allocate|offline]
              [--revision N] [--wait-ms N] [--token-file PATH]  Inspect or change one disk's persistent operator policy.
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
static void ManageDiskPolicy(kyte::root::RootServerClient& root, const Arguments& args) {
  using namespace kyte::root;
  DiskPolicyRequest request;
  request.disk_id = args.Required("--disk");
  request.ip = args.Get("--ip");
  request.node_id = args.Get("--node");
  const auto mode = args.Get("--mode");
  const auto desired = DiskPolicy::Parse(mode);
  const uint64_t wait_ms = args.Number<uint64_t>("--wait-ms", 0);
  if ((!mode.empty() && !desired) || (wait_ms && desired == DiskAccess::Active))
    throw std::invalid_argument("expected active, no-allocate or offline; only restrictive modes accept --wait-ms");
  if (!desired && !args.Get("--revision").empty()) throw std::invalid_argument("--revision requires --mode");
  const auto* env = std::getenv("KYTE_RS_DISK_ADMIN_TOKEN_FILE");
  Check(DiskPolicy::ReadToken(args.Get("--token-file", env ? env : ""), request.token));
  auto state = root.ManageDisk(request);
  Check(state.status);
  if (desired) {
    request.desired = desired;
    request.expected_revision = args.Number<uint64_t>("--revision", state.policy.revision);
    state = root.ManageDisk(request);
    Check(state.status);
  }
  if (wait_ms) {
    if (state.policy.access == DiskAccess::Active) throw std::invalid_argument("--wait-ms requires a restriction");
    const auto revision = state.policy.revision;
    const auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(std::min<uint64_t>(wait_ms, LeasePolicy::kMaxIntervalSeconds * 2000 + 1000));
    request.desired.reset();
    while (state.retry_after_us) {
      const auto left =
          std::chrono::duration_cast<std::chrono::microseconds>(deadline - std::chrono::steady_clock::now()).count();
      if (left <= 0) throw std::runtime_error("disk policy committed, prior lease has not been confirmed expired");
      std::this_thread::sleep_for(
          std::chrono::microseconds(std::min<uint64_t>({uint64_t(left), state.retry_after_us, 1'000'000})));
      const auto remaining =
          std::chrono::duration_cast<std::chrono::microseconds>(deadline - std::chrono::steady_clock::now()).count();
      if (remaining <= 0) throw std::runtime_error("disk policy committed, wait deadline expired");
      state = root.ManageDisk(request, remaining);
      Check(state.status);
      if (state.policy.revision != revision) throw std::runtime_error("disk policy changed while waiting");
    }
  }
  std::cout << "disk=" << request.disk_id << " mode=" << DiskPolicy::Name(state.policy.access)
            << " revision=" << state.policy.revision << " prior_lease_remaining_us=" << state.retry_after_us << '\n';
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
    args.Only({"--limit", "--after", "--restricted"});
  else if (cmd == "disk-policy")
    args.Only({"--disk", "--ip", "--node", "--mode", "--revision", "--token-file", "--wait-ms"});
  else if (cmd == "metrics")
    args.Only({"--endpoint"});
  else
    throw std::invalid_argument("unknown command");
  std::vector<ChunkServerEndpoint> seeds;
  if (!MembershipPolicy::ParseEndpoints(args.Roots(), seeds).ok())
    throw std::invalid_argument("invalid RootServer seeds");
  RootServerClient root(seeds);
  if (cmd == "disk-policy") {
    ManageDiskPolicy(root, args);
    return 0;
  }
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
  const auto restricted = args.Number<unsigned>("--restricted", 0);
  if (restricted > 1) throw std::invalid_argument("--restricted must be 0 or 1");
  if (restricted) page.view = DiskPage::View::Restricted;
  if (!MembershipPolicy::Validate(page).ok()) throw std::invalid_argument("invalid disk cursor or limit");
  for (;;) {
    std::vector<LiveDisk> disks;
    Check(root.ListDisks(page, disks));
    for (const auto& d : disks)
      std::cout << "disk=" << d.disk_id << " node=" << d.node_id << " cs=" << d.endpoint.ip << ':' << d.endpoint.port
                << " session=" << d.session << " placement=" << unsigned(d.accepts_new_groups)
                << " access=" << DiskPolicy::Name(d.access) << " lease_us=" << d.remaining_lease_us << '\n';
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
