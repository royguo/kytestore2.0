cmake_minimum_required(VERSION 3.20)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(KyteStoreCache VERSION 0.1.0 LANGUAGES C CXX)
  include(GNUInstallDirs)
  include(CTest)
  set(KYTESTORE_SDK_ROOT "" CACHE PATH "Installed KyteStore SDK prefix")
  unset(KyteStoreClient_DIR CACHE)
  find_package(KyteStoreClient CONFIG REQUIRED PATHS "${KYTESTORE_SDK_ROOT}" NO_DEFAULT_PATH)
  set(KYTE_CACHE_STANDALONE ON)
endif()

# Keep the embedded engine private to this plugin, including its C++ ABI and build options.
if(NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/rocksdb/include/rocksdb/db.h")
  message(FATAL_ERROR "Initialize plugin/cache/third_party/rocksdb or use ./build_plugins.sh --plugin cache")
endif()
if(KYTE_CACHE_STANDALONE AND EXISTS "${KYTESTORE_SDK_ROOT}/manifest.json")
  file(READ "${KYTESTORE_SDK_ROOT}/manifest.json" manifest)
  string(JSON runtime GET "${manifest}" cxx_runtime)
  if(runtime STREQUAL "libcxx" AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "Use Clang with this libc++ SDK")
  endif()
  if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    string(REPLACE "xx" "++" stdlib "${runtime}")
    string(FIND " ${CMAKE_CXX_FLAGS} " " -stdlib=${stdlib} " sdk_stdlib_flag)
    if(sdk_stdlib_flag EQUAL -1)
      string(APPEND CMAKE_CXX_FLAGS " -stdlib=${stdlib}")
    endif()
  endif()
endif()
set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
set(CMAKE_POLICY_DEFAULT_CMP0126 NEW)
set(ARTIFACT_SUFFIX "-kytestore-cache")
foreach(option WITH_TESTS WITH_CORE_TOOLS WITH_TOOLS WITH_TRACE_TOOLS WITH_BENCHMARK_TOOLS WITH_GFLAGS
    WITH_LIBURING FAIL_ON_WARNINGS ROCKSDB_BUILD_SHARED)
  set(${option} OFF)
endforeach()
# Use the same Snappy development package as the core build. Keep other codecs out of this engine.
find_package(Snappy CONFIG REQUIRED)
set(WITH_SNAPPY ON)
foreach(codec WITH_ZSTD WITH_LZ4 WITH_ZLIB WITH_BZ2)
  set(${codec} OFF)
endforeach()
set(PORTABLE ON)
# The SDK's Snappy package is built without RTTI. Keep this ABI private to the embedded engine.
set(USE_RTTI OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
add_subdirectory(third_party/rocksdb upstream EXCLUDE_FROM_ALL)
set_target_properties(rocksdb-kytestore-cache PROPERTIES EXPORT_NAME cache_engine)
target_compile_definitions(rocksdb-kytestore-cache PRIVATE ROCKSDB_NAMESPACE=kytestore_cache_engine)

add_library(kytestore_cache STATIC
  src/cache.cc
  src/descriptor.cc
  src/bucket/admission.cc
  src/bucket/bucket.cc
  src/bucket/blob_fs/filesystem.cc
  src/bucket/blob_fs/reader.cc
  src/bucket/blob_fs/writer.cc
  src/bucket/compaction.cc
  src/eviction/worker.cc
  src/bucket/file_directory.cc
  src/bucket/files.cc
  src/shard/forwarding.cc
  src/shard/wire.cc
  src/shard/ownership.cc
  src/shard/shard.cc
  src/shard/plan.cc
  src/bucket/publisher.cc
  src/bucket/policy.cc
  src/bucket/store.cc
  src/bucket/ttl.cc)
add_library(KyteStore::cache ALIAS kytestore_cache)
set_target_properties(kytestore_cache PROPERTIES EXPORT_NAME cache POSITION_INDEPENDENT_CODE ON)
target_compile_features(kytestore_cache PUBLIC cxx_std_17)
find_package(Threads REQUIRED)
target_link_libraries(kytestore_cache PUBLIC KyteStore::sdk PRIVATE rocksdb-kytestore-cache Threads::Threads ${CMAKE_DL_LIBS})
target_compile_definitions(kytestore_cache PRIVATE ROCKSDB_NAMESPACE=kytestore_cache_engine)
target_compile_features(kytestore_cache PRIVATE cxx_std_20)
foreach(target rocksdb-kytestore-cache kytestore_cache)
  target_compile_options(${target} PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-rtti>)
endforeach()
target_include_directories(kytestore_cache PRIVATE src third_party/rocksdb/include PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)

if(DEFINED stdlib)
  target_compile_options(kytestore_cache INTERFACE "-stdlib=${stdlib}")
  target_link_options(kytestore_cache INTERFACE "-stdlib=${stdlib}")
endif()
install(FILES third_party/rocksdb/COPYING third_party/rocksdb/LICENSE.Apache third_party/rocksdb/LICENSE.leveldb
  DESTINATION ${CMAKE_INSTALL_DATADIR}/licenses/kytestore-cache/rocksdb COMPONENT Cache)
install(DIRECTORY third_party/rocksdb/utilities/transactions/lock/range/range_tree/lib/
  DESTINATION ${CMAKE_INSTALL_DATADIR}/licenses/kytestore-cache/rocksdb/range_tree COMPONENT Cache
  FILES_MATCHING PATTERN "COPYING.*" PATTERN "README" PATTERN "ft" EXCLUDE PATTERN "locktree" EXCLUDE
  PATTERN "portability" EXCLUDE PATTERN "util" EXCLUDE)
install(TARGETS kytestore_cache rocksdb-kytestore-cache EXPORT KyteStoreCacheTargets
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR} COMPONENT Cache)
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR} COMPONENT Cache)
install(EXPORT KyteStoreCacheTargets NAMESPACE KyteStore::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/KyteStoreCache COMPONENT Cache)
install(FILES KyteStoreCacheConfig.cmake DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/KyteStoreCache COMPONENT Cache)
if(TARGET kytestore_bundle_targets)
  add_dependencies(kytestore_bundle_targets kytestore_cache)
endif()
if(BUILD_TESTING)
  add_executable(kytestore_cache_contract tests/contract.cc tests/file_faults.cc)
  target_link_options(kytestore_cache_contract PRIVATE
    -Wl,--wrap=kytestore_blob_change_lease -Wl,--wrap=kytestore_blob_change_lease_heads
    -Wl,--wrap=kytestore_blob_sync -Wl,--wrap=kytestore_blob_stat
    -Wl,--wrap=kytestore_blob_inspect_lease -Wl,--wrap=kytestore_blob_append_with_timeout
    -Wl,--wrap=kytestore_blob_pread_with_timeout -Wl,--wrap=kytestore_blob_topology_list
    -Wl,--wrap=kytestore_blob_read_assignments
    -Wl,--wrap=kytestore_blob_peer_call -Wl,--wrap=kytestore_blob_peer_reply_set)
  target_compile_features(kytestore_cache_contract PRIVATE cxx_std_20)
  target_link_libraries(kytestore_cache_contract PRIVATE KyteStore::cache)
  target_compile_options(kytestore_cache_contract PRIVATE -UNDEBUG)
  add_test(NAME cache_entry_contract COMMAND kytestore_cache_contract)
  add_executable(kytestore_cache_wire_test tests/wire_test.cc)
  target_link_libraries(kytestore_cache_wire_test PRIVATE KyteStore::cache)
  target_include_directories(kytestore_cache_wire_test PRIVATE src)
  target_compile_features(kytestore_cache_wire_test PRIVATE cxx_std_20)
  target_compile_options(kytestore_cache_wire_test PRIVATE -UNDEBUG)
  add_test(NAME cache_peer_wire COMMAND kytestore_cache_wire_test)
  add_executable(kytestore_cache_bucket_test tests/bucket_test.cc)
  target_link_libraries(kytestore_cache_bucket_test PRIVATE KyteStore::cache)
  target_include_directories(kytestore_cache_bucket_test PRIVATE src third_party/rocksdb/include)
  target_compile_definitions(kytestore_cache_bucket_test PRIVATE ROCKSDB_NAMESPACE=kytestore_cache_engine)
  target_compile_features(kytestore_cache_bucket_test PRIVATE cxx_std_20)
  target_compile_options(kytestore_cache_bucket_test PRIVATE -UNDEBUG -fno-rtti)
  add_test(NAME cache_bucket_rocksdb COMMAND kytestore_cache_bucket_test)
  set_tests_properties(cache_bucket_rocksdb PROPERTIES TIMEOUT 60)
endif()
