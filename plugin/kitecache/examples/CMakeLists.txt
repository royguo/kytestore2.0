cmake_minimum_required(VERSION 3.20)
project(KiteCacheExample LANGUAGES CXX)

find_package(KiteCache CONFIG REQUIRED)
add_executable(kitecache_example example.cc)
target_link_libraries(kitecache_example PRIVATE KyteStore::kitecache)
