cmake_minimum_required(VERSION 3.20)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR
   AND NOT DEFINED CMAKE_TOOLCHAIN_FILE AND "$ENV{CMAKE_TOOLCHAIN_FILE}" STREQUAL ""
   AND NOT DEFINED CMAKE_C_COMPILER AND NOT DEFINED CMAKE_CXX_COMPILER
   AND "$ENV{CC}" STREQUAL "" AND "$ENV{CXX}" STREQUAL "")
  set(CMAKE_TOOLCHAIN_FILE "${CMAKE_CURRENT_SOURCE_DIR}/cmake/ClangLibcxx.cmake" CACHE FILEPATH "KyteStore native toolchain")
endif()
project(KyteStore2 VERSION 0.0.1 LANGUAGES C CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
option(KYTE_RELEASE_BUNDLE "Use portable source paths in release diagnostics" OFF)
if(KYTE_RELEASE_BUNDLE)
  add_compile_options("-ffile-prefix-map=${PROJECT_SOURCE_DIR}=."
    "-ffile-prefix-map=${PROJECT_BINARY_DIR}=build" "-ffile-prefix-map=${SPDK_ROOT}=spdk"
    "-ffile-prefix-map=${PHOTON_ROOT}=photon")
endif()
set(KYTE_PROCESS_ALLOCATOR "jemalloc" CACHE STRING "Process allocator for KyteStore executables: jemalloc or system")
set_property(CACHE KYTE_PROCESS_ALLOCATOR PROPERTY STRINGS jemalloc system)
add_library(kytestore_process_allocator INTERFACE)
if(KYTE_PROCESS_ALLOCATOR STREQUAL "jemalloc")
  find_library(KYTE_JEMALLOC_LIBRARY NAMES jemalloc REQUIRED)
  target_link_libraries(kytestore_process_allocator INTERFACE
    -Wl,--no-as-needed "${KYTE_JEMALLOC_LIBRARY}" -Wl,--as-needed)
  target_compile_definitions(kytestore_process_allocator INTERFACE KYTE_PROCESS_JEMALLOC=1)
elseif(NOT KYTE_PROCESS_ALLOCATOR STREQUAL "system")
  message(FATAL_ERROR "KYTE_PROCESS_ALLOCATOR must be jemalloc or system")
endif()
include(CTest)
option(KYTE_ENABLE_FAULT_INJECTION "Compile deterministic fault hooks (test/chaos builds only)" OFF)
option(KYTE_ENABLE_COVERAGE "Instrument our production code for GCC coverage" OFF)
if(KYTE_ENABLE_COVERAGE)
  if(NOT CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    message(FATAL_ERROR "Coverage currently requires GCC/gcov")
  endif()
  add_compile_options(--coverage -O0 -g -fprofile-update=atomic)
  add_link_options(--coverage)
endif()

add_library(kyte_common STATIC src/common/common.cc)
target_include_directories(kyte_common PUBLIC include)
target_compile_features(kyte_common PUBLIC cxx_std_20)
foreach(module rootserver metaserver chunkserver)
  add_library(kyte_${module} STATIC src/${module}/${module}.cc)
  target_link_libraries(kyte_${module} PUBLIC kyte_common)
endforeach()
# Only our executables select a process allocator. The installable Client .so
# deliberately does not interpose malloc/new in an embedding application.
# Experimental code intentionally has no target/dependency in the normal build.

find_package(Threads REQUIRED)
option(KYTE_ENABLE_MYSQL "Build the MySQL metadata backend and distributed control plane" OFF)
add_library(kyte_metastore STATIC src/metastore/options.cc src/metastore/schema.cc)
target_include_directories(kyte_metastore PUBLIC include)
if(KYTE_ENABLE_MYSQL)
  find_path(KYTE_MARIADB_INCLUDE mysql.h PATH_SUFFIXES mariadb REQUIRED)
  find_library(KYTE_MARIADB_LIBRARY NAMES mariadb REQUIRED)
  target_sources(kyte_metastore PRIVATE src/metastore/mysql/session.cc src/metastore/mysql/schema.cc)
  target_include_directories(kyte_metastore SYSTEM PRIVATE "${KYTE_MARIADB_INCLUDE}")
  target_link_libraries(kyte_metastore PRIVATE "${KYTE_MARIADB_LIBRARY}" Threads::Threads)
endif()

add_library(kytestore_util STATIC src/common/crc32c.cc src/common/log.cc src/common/request_context.cc src/common/fault_injection.cc src/common/memory_budget.cc src/common/thread_placement.cc)
target_sources(kytestore_process_allocator INTERFACE ${PROJECT_SOURCE_DIR}/src/common/process_memory.cc)
target_link_libraries(kytestore_process_allocator INTERFACE kytestore_util)
if(KYTE_ENABLE_FAULT_INJECTION)
  target_compile_definitions(kytestore_util PUBLIC KYTE_ENABLE_FAULT_INJECTION=1)
endif()
target_include_directories(kytestore_util PUBLIC include)
set_target_properties(kytestore_util PROPERTIES POSITION_INDEPENDENT_CODE ON
  CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)
add_library(kyte_local_chunk STATIC src/chunkserver/chunk_header.cc src/chunkserver/chunk_scrubber.cc src/chunkserver/repair_bandwidth.cc src/chunkserver/chunk_repair.cc src/chunkserver/ec_repair.cc src/chunkserver/local_chunk.cc src/chunkserver/local_kv.cc)
target_link_libraries(kyte_local_chunk PUBLIC Threads::Threads kytestore_util)
target_include_directories(kyte_local_chunk PUBLIC include)
option(KYTE_ENABLE_PHOTON "Build the Linux Photon TCP client and runtime" OFF)
option(KYTE_ENABLE_SPDK "Build owner-thread Photon/SPDK Blobstore backends" OFF)
option(KYTE_ENABLE_IO_ENGINE_EXPERIMENTS "Build opt-in ChunkServer io_uring engines on Linux" OFF)
if(KYTE_ENABLE_IO_ENGINE_EXPERIMENTS)
  if(NOT KYTE_ENABLE_SPDK OR NOT KYTE_ENABLE_PHOTON)
    message(FATAL_ERROR "IO engine experiments require KYTE_ENABLE_SPDK and KYTE_ENABLE_PHOTON")
  endif()
  find_path(KYTE_URING_INCLUDE liburing.h REQUIRED)
  find_library(KYTE_URING_LIBRARY uring REQUIRED)
endif()
set(PHOTON_ROOT "" CACHE PATH "Photon build directory (include/, output/libphoton.a)")
set(LIBAIO_LIBRARY "" CACHE FILEPATH "libaio library")
if(KYTE_ENABLE_PHOTON)
  if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "The Photon runtime requires Linux")
  endif()
  find_package(OpenSSL REQUIRED)
  find_package(ZLIB REQUIRED)
  find_package(Threads REQUIRED)
  if(NOT EXISTS "${PHOTON_ROOT}/output/libphoton.a" OR NOT EXISTS "${LIBAIO_LIBRARY}")
    message(FATAL_ERROR "Set PHOTON_ROOT and LIBAIO_LIBRARY; see docs/publish/build.md")
  endif()
  add_library(kyte_photon_runtime INTERFACE)
  target_include_directories(kyte_photon_runtime SYSTEM INTERFACE "${PHOTON_ROOT}/include")
  target_link_libraries(kyte_photon_runtime INTERFACE "${PHOTON_ROOT}/output/libphoton.a"
    OpenSSL::SSL OpenSSL::Crypto ZLIB::ZLIB "${LIBAIO_LIBRARY}" Threads::Threads ${CMAKE_DL_LIBS})

  if(KYTE_ENABLE_IO_ENGINE_EXPERIMENTS)
    if(EXISTS "${PHOTON_ROOT}/CMakeCache.txt")
      file(STRINGS "${PHOTON_ROOT}/CMakeCache.txt" photon_uring_disabled REGEX "^PHOTON_ENABLE_URING:BOOL=(OFF|FALSE|0)$")
      if(photon_uring_disabled)
        message(FATAL_ERROR "Rebuild PHOTON_ROOT with PHOTON_ENABLE_URING=ON for the experimental file engine")
      endif()
    endif()
    target_link_libraries(kyte_photon_runtime INTERFACE "${KYTE_URING_LIBRARY}")
  endif()
  # Shared CRC/log utilities contain no server, local store or journal code.
  add_library(kytestore_chunkserver_client STATIC src/client/chunkserver_client.cc src/client/chunkserver_route.cc src/common/photon_log.cc)
  target_include_directories(kytestore_chunkserver_client PUBLIC include)
  target_link_libraries(kytestore_chunkserver_client PUBLIC kyte_photon_runtime kytestore_util)
  add_library(kytestore_client_core STATIC src/client/client_core.cc src/client/client_metrics.cc)
  target_include_directories(kytestore_client_core PUBLIC include)
  target_link_libraries(kytestore_client_core PUBLIC kytestore_chunkserver_client)
  set_target_properties(kytestore_chunkserver_client kytestore_client_core PROPERTIES
    POSITION_INDEPENDENT_CODE ON CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)

  add_library(kytestore_client SHARED src/client/client_c.cc)
  target_link_libraries(kytestore_client PRIVATE kytestore_client_core)
  target_include_directories(kytestore_client PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include> $<INSTALL_INTERFACE:include>)
  set_target_properties(kytestore_client PROPERTIES VERSION 7.0.0 SOVERSION 7
    EXPORT_NAME client CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)
  target_link_options(kytestore_client PRIVATE -Wl,--no-undefined
    "-Wl,--version-script=${CMAKE_CURRENT_SOURCE_DIR}/src/client/client.map")
  set_property(TARGET kytestore_client APPEND PROPERTY LINK_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/src/client/client.map")
  add_library(KyteStore::client ALIAS kytestore_client)
  add_library(kytestore_sdk_cpp INTERFACE)
  target_link_libraries(kytestore_sdk_cpp INTERFACE kytestore_client)
  target_compile_features(kytestore_sdk_cpp INTERFACE cxx_std_17)
  set_target_properties(kytestore_sdk_cpp PROPERTIES EXPORT_NAME sdk_cpp)
  add_library(KyteStore::sdk_cpp ALIAS kytestore_sdk_cpp)

  include(GNUInstallDirs)
  include(CMakePackageConfigHelpers)
  install(TARGETS kytestore_client kytestore_sdk_cpp EXPORT KyteStoreClientTargets
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR})
  install(FILES include/kytestore/c/client_metrics.h include/kytestore/c/client.h include/kytestore/c/status.h include/kytestore/c/io_limits.h DESTINATION include/kytestore/c)
  install(FILES include/kytestore/sdk.h include/kytestore/chunk_sdk.h include/kytestore/blob_sdk.h
    include/kytestore/sdk_status.h include/kytestore/chunk_options.h include/kytestore/replica_type.h
    DESTINATION include/kytestore)
  configure_package_config_file(cmake/KyteStoreClientConfig.cmake.in
    "${CMAKE_CURRENT_BINARY_DIR}/KyteStoreClientConfig.cmake"
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/KyteStoreClient)
  write_basic_package_version_file("${CMAKE_CURRENT_BINARY_DIR}/KyteStoreClientConfigVersion.cmake"
    VERSION 7.0.0 COMPATIBILITY SameMajorVersion)
  install(EXPORT KyteStoreClientTargets NAMESPACE KyteStore::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/KyteStoreClient)
  install(FILES "${CMAKE_CURRENT_BINARY_DIR}/KyteStoreClientConfig.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/KyteStoreClientConfigVersion.cmake"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/KyteStoreClient)

  add_library(kytestore_chunkserver_runtime STATIC src/service/store_identity.cc src/service/chunkserver_membership.cc src/client/replica_client.cc src/service/mock_repair_topology.cc src/common/photon_memory.cc
    src/transport/photon_chunk_server.cc src/chunkserver/photon_chunk_meta_checkpoint.cc
    src/chunkserver/chunk_journal.cc src/chunkserver/chunk_journal_reader.cc src/chunkserver/chunk_recovery.cc
    src/service/chunkserver_host.cc src/service/maintenance_scheduler.cc src/service/process_resources.cc)
  target_link_libraries(kytestore_chunkserver_runtime PUBLIC kyte_local_chunk kyte_photon_runtime PRIVATE kytestore_chunkserver_client)
  # Internal convenience target for tools that use both endpoints.
  add_library(kyte_photon INTERFACE)
  target_link_libraries(kyte_photon INTERFACE kytestore_chunkserver_runtime kytestore_chunkserver_client)
  add_library(kyte_file_chunk STATIC EXCLUDE_FROM_ALL src/chunkserver/file_chunk_fs.cc)
  target_link_libraries(kyte_file_chunk PUBLIC kyte_photon)
  add_executable(kyte_chunk_demo tools/chunk_demo.cc)
  target_link_libraries(kyte_chunk_demo PRIVATE kytestore_chunkserver_client)
endif()

set(SPDK_ROOT "" CACHE PATH "SPDK v25.09 source/build directory")
if(KYTE_ENABLE_SPDK)
  if(NOT KYTE_ENABLE_PHOTON)
    message(FATAL_ERROR "KYTE_ENABLE_SPDK requires KYTE_ENABLE_PHOTON")
  endif()
  find_package(PkgConfig REQUIRED)
  # SPDK's generated static dependency graph includes the matching DPDK build.
  set(ENV{PKG_CONFIG_PATH} "${SPDK_ROOT}/build/lib/pkgconfig:$ENV{PKG_CONFIG_PATH}")
  pkg_check_modules(SPDK REQUIRED spdk_blob spdk_blob_bdev spdk_bdev_malloc spdk_bdev_aio spdk_bdev_nvme spdk_env_dpdk spdk_syslibs)
  include(cmake/SpdkModules.cmake)
  execute_process(COMMAND "${PKG_CONFIG_EXECUTABLE}" --static --libs
    spdk_blob spdk_blob_bdev spdk_bdev_malloc spdk_bdev_aio spdk_bdev_nvme spdk_env_dpdk spdk_syslibs
    OUTPUT_VARIABLE SPDK_LINK_FLAGS OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
  separate_arguments(SPDK_LINK_FLAGS UNIX_COMMAND "${SPDK_LINK_FLAGS}")
  set(SPDK_LIBRARY_PATHS)
  foreach(flag IN LISTS SPDK_LINK_FLAGS)
    if(flag MATCHES "^-L(.+)")
      list(APPEND SPDK_LIBRARY_PATHS "${CMAKE_MATCH_1}")
    endif()
  endforeach()
  set(SPDK_STATIC_LINK)
  foreach(flag IN LISTS SPDK_LINK_FLAGS)
    if(flag MATCHES "^-lspdk_(blob_bdev|bdev_aio)$" OR flag MATCHES "/libspdk_(blob_bdev|bdev_aio)[.]a$")
      continue() # Supplied by kyte_spdk_modules, including its module registration.
    elseif(flag MATCHES "^-l((spdk|rte)_.+)")
      # Module constructors register the malloc bdev and software acceleration.
      find_file(SPDK_ARCHIVE "lib${CMAKE_MATCH_1}.a" PATHS ${SPDK_LIBRARY_PATHS} NO_DEFAULT_PATH REQUIRED)
      list(APPEND SPDK_STATIC_LINK "-Wl,--whole-archive,${SPDK_ARCHIVE},--no-whole-archive")
      unset(SPDK_ARCHIVE CACHE)
    elseif(flag MATCHES "/lib(spdk|rte)_[^/]+[.]a$")
      list(APPEND SPDK_STATIC_LINK "-Wl,--whole-archive,${flag},--no-whole-archive")
    elseif(flag STREQUAL "-Wl,--whole-archive" OR flag STREQUAL "-Wl,--no-whole-archive")
      # Keep each archive's registration flag indivisible: CMake may otherwise
      # deduplicate/reorder repeated flags and discard DPDK mempool constructors.
    else()
      list(APPEND SPDK_STATIC_LINK "${flag}")
    endif()
  endforeach()
  add_library(kyte_spdk STATIC src/chunkserver/spdk_chunk.cc src/service/chunk_fs_factory.cc)
  target_include_directories(kyte_spdk SYSTEM PRIVATE "${SPDK_ROOT}" "${SPDK_ROOT}/include" ${SPDK_INCLUDE_DIRS})
  target_link_libraries(kyte_spdk PUBLIC kyte_photon $<TARGET_OBJECTS:kyte_spdk_modules>
    "-Wl,--start-group" ${SPDK_STATIC_LINK} "-Wl,--end-group")
  add_executable(kytestore_chunkserver tools/chunkserver.cc)
  if(KYTE_ENABLE_IO_ENGINE_EXPERIMENTS)
    target_compile_definitions(kyte_spdk PRIVATE KYTE_IO_ENGINE_EXPERIMENTS)
    target_compile_definitions(kyte_file_chunk PRIVATE KYTE_IO_ENGINE_EXPERIMENTS)
    target_link_libraries(kyte_spdk PRIVATE kyte_file_chunk)
  endif()
  target_link_libraries(kytestore_chunkserver PRIVATE kyte_spdk)
  add_executable(kyte_spdk_demo tools/spdk_chunk_demo.cc)
  target_link_libraries(kyte_spdk_demo PRIVATE kyte_spdk)
  # Photon's exported sys/socket.h is C++-only. Keep its include path out of the C decoder.
  add_library(kyte_image_identity OBJECT tools/chunk_tools/image_identity.c)
  target_include_directories(kyte_image_identity SYSTEM PRIVATE "${SPDK_ROOT}" "${SPDK_ROOT}/include")
  add_executable(chunk_tools tools/chunk_tools/main.cc tools/chunk_tools/offline.cc
    tools/chunk_tools/online.cc tools/chunk_tools/status.cc $<TARGET_OBJECTS:kyte_image_identity>)
  target_include_directories(chunk_tools SYSTEM PRIVATE "${SPDK_ROOT}" "${SPDK_ROOT}/include")
  target_compile_definitions(chunk_tools PRIVATE KYTE_TOOLS_VERSION="${PROJECT_VERSION}")
  target_link_libraries(chunk_tools PRIVATE kyte_spdk CURL::libcurl)
  set_target_properties(kytestore_chunkserver chunk_tools kyte_chunk_demo kyte_spdk_demo
    PROPERTIES INSTALL_RPATH "$ORIGIN/../${CMAKE_INSTALL_LIBDIR}")
  set_target_properties(kytestore_client PROPERTIES INSTALL_RPATH "$ORIGIN")
  install(TARGETS kytestore_chunkserver chunk_tools kyte_chunk_demo kyte_spdk_demo
          RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
  install(PROGRAMS scripts/stop-chunkserver.py DESTINATION ${CMAKE_INSTALL_BINDIR})
  install(FILES cmake/release/openssl.cnf DESTINATION share/kytestore)
  install(FILES LICENSE THIRD_PARTY.md DESTINATION share/licenses/kytestore)
  install(DIRECTORY docs/publish/ DESTINATION share/doc/kytestore FILES_MATCHING PATTERN "*.md")
endif()

if(KYTE_ENABLE_PHOTON)
  find_package(Protobuf REQUIRED)
  find_package(CURL 7.85 REQUIRED)
  find_path(SNAPPY_INCLUDE_DIR snappy.h REQUIRED)
  find_library(SNAPPY_LIBRARY snappy REQUIRED)
  protobuf_generate_cpp(METRICS_PROTO_SOURCES METRICS_PROTO_HEADERS proto/prometheus/remote_write.proto)
  add_library(kyte_metrics_proto STATIC ${METRICS_PROTO_SOURCES})
  target_link_libraries(kyte_metrics_proto PUBLIC protobuf::libprotobuf-lite)
  target_include_directories(kyte_metrics_proto PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")
  # Encoding owns no Photon runtime or ChunkServer callbacks. The owner-bound
  # reporter lives with the server, avoiding a reverse static-library dependency.
  add_library(kyte_metrics STATIC src/service/metrics_encoder.cc)
  target_include_directories(kyte_metrics PRIVATE ${SNAPPY_INCLUDE_DIR})
  target_include_directories(kyte_metrics PUBLIC include)
  target_link_libraries(kyte_metrics PRIVATE kyte_metrics_proto ${SNAPPY_LIBRARY} kytestore_util)
  target_sources(kytestore_chunkserver_runtime PRIVATE src/service/chunkserver_admin.cc src/service/metrics_reporter.cc)
  target_link_libraries(kytestore_chunkserver_runtime PUBLIC kyte_metrics PRIVATE CURL::libcurl)
endif()

# Standalone owner-local admission control has no Photon or storage dependency.
add_library(kyte_admission STATIC src/service/admission.cc)
target_include_directories(kyte_admission PUBLIC include)
add_library(kyte_server_config STATIC src/service/chunkserver_config.cc src/service/metrics_config.cc)
target_include_directories(kyte_server_config PUBLIC include)
if(KYTE_ENABLE_IO_ENGINE_EXPERIMENTS)
  target_compile_definitions(kyte_server_config PRIVATE KYTE_IO_ENGINE_EXPERIMENTS)
endif()
target_link_libraries(kyte_server_config PUBLIC kyte_admission)

if(KYTE_ENABLE_PHOTON)
  target_link_libraries(kytestore_chunkserver_runtime PUBLIC kyte_admission kyte_server_config)
endif()


add_subdirectory(tests)

get_property(kytestore_targets DIRECTORY PROPERTY BUILDSYSTEM_TARGETS)
foreach(kytestore_target IN LISTS kytestore_targets)
  get_target_property(kytestore_type ${kytestore_target} TYPE)
  if(kytestore_type STREQUAL "EXECUTABLE")
    target_link_libraries(${kytestore_target} PRIVATE kytestore_process_allocator)
  endif()
endforeach()
