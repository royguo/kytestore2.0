#include <string>
extern "C" int kytestore_test_client_c(int, char**);
namespace kytestore::tests::sdk {
int Entry(int, char**);
}
int main(int argc, char** argv) {
  if (argc < 3 || std::string(argv[1]) != "--case") return 2;
  if (std::string(argv[2]) == "client_c") return kytestore_test_client_c(argc - 2, argv + 2);
  if (std::string(argv[2]) == "sdk") return kytestore::tests::sdk::Entry(argc - 2, argv + 2);
  return 2;
}
