#include <cassert>
#include <filesystem>
#include <fstream>
#include <stdexcept>

#include "service/mock_repair_topology.h"

namespace kytestore::tests::repair_topology_file {
using namespace kyte::v2::local;
using Row = std::array<std::string, 15>;
static std::string Line(const Row& fields) {
  std::string line;
  for (const auto& field : fields) line += field + " ";
  return line + "\n";
}
int Entry(int argc, char** argv) {
  assert(argc == 2);
  std::filesystem::path path = std::filesystem::path(argv[1]) / "topology";
  Row row{"7",
          "8192",
          "65536",
          "sealed",
          "81",
          "replica",
          "-",
          "127.0.0.1",
          "65535",
          "7",
          "-",
          "9",
          "0+1",
          std::string(32, 'a'),
          std::string(32, 'b')};
  MockRepairTopologyClient source;
  RepairTopology info;
  assert(source.Load(path).code == Code::kInvalidArgument);
  assert(source.Resolve(7, info, {}).code == Code::kNotFound);
  const auto good = Line(row);
  auto load = [&](const std::string& text) {
    std::ofstream(path) << text;
    return source.Load(path);
  };
  auto verify = [&] {
    assert(source.Resolve(7, info, {}).ok() && info.revision == 9 && info.sources.size() == 2);
    assert(info.sources.back().port == 65535 && info.sources.front().chunk_id == 7);
    assert(info.discarded.size() == 1 && info.discarded[0].count == 1);
  };
  assert(load("# two replicas\n\n" + good + good).ok());
  verify();
  for (const auto& [field, value] :
       std::vector<std::pair<size_t, std::string>>{{0, "-1"},
                                                   {1, "bad"},
                                                   {2, "0"},
                                                   {3, "writable"},
                                                   {5, "ec_2"},
                                                   {5, "ec_0_1"},
                                                   {5, "ec_80_2"},
                                                   {5, "unknown"},
                                                   {6, "64"},
                                                   {7, "bad-address"},
                                                   {8, "65536"},
                                                   {8, "0"},
                                                   {9, "8"},
                                                   {10, "1"},
                                                   {11, "0"},
                                                   {12, "1"},
                                                   {12, "0+0"},
                                                   {12, "0+1,0+1"},
                                                   {13, std::string(KYTESTORE_NODE_ID_MAX + 1, 'a')}}) {
    auto bad = row;
    bad[field] = value;
    if (load(good + Line(bad)).code != Code::kInvalidArgument)
      throw std::runtime_error("accepted field " + std::to_string(field) + "=" + value);
    verify();
  }
  auto conflict = row;
  conflict[11] = "10";
  assert(load(good + Line(conflict)).code == Code::kInvalidArgument);
  assert(load("7 8\n").code == Code::kInvalidArgument);
  assert(load(good.substr(0, good.size() - 1) + " extra\n").code == Code::kInvalidArgument);
  std::string many;
  for (size_t i = 0; i <= 64; ++i) many += good;
  assert(load(many).code == Code::kInvalidArgument);
  verify();
  row[5] = "ec_2_1";
  row[6] = "0";
  row[10] = "2";
  row[9] = "12";
  row[12] = "-";
  assert(load(Line(row)).ok());
  assert(source.Resolve(7, info, {}).ok() && info.ec.data_units == 2 && info.sources[0].shard == 2);
  assert(source.Resolve(7, info, IoDeadline(0)).code == Code::kDeadlineExceeded);
  assert(load("# removed\n").ok() && source.Resolve(7, info, {}).code == Code::kNotFound);
  return 0;
}
}  // namespace kytestore::tests::repair_topology_file
