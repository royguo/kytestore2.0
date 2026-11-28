find_package(Python3 REQUIRED COMPONENTS Interpreter)
add_executable(kytestore_ut main.cc blob_sdk_test.cc blob_read_map_test.cc metaserver_api_test.cc metastore_test.cc control_endpoint_pool_test.cc root_wire_test.cc lifecycle_test.cc memory_test.cc memory_budget_test.cc log_test.cc crc32c_test.cc server_config_test.cc
  chunk_rpc_queue_test.cc blob_read_planner_test.cc ec_repair_test.cc localkv_test.cc local_chunk_test.cc metadata_test.cc spdk_shutdown_test.cc admission_test.cc)
set_target_properties(kytestore_ut PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
target_sources(kytestore_ut PRIVATE metaserver_fixture.cc metaserver_service_test.cc id_allocator_test.cc metadata_gc_test.cc metaserver_placement_test.cc
  metaserver_replica_health_test.cc stripe_encoder_test.cc blob_recovery_read_planner_test.cc)
target_link_libraries(kytestore_ut PRIVATE kyte_stripe_encoder kyte_recovery_read_planner)
target_compile_options(kytestore_ut PRIVATE -UNDEBUG)
target_compile_definitions(kytestore_ut PRIVATE
  KYTE_TEST_SOURCE_DIR="${PROJECT_SOURCE_DIR}" KYTE_TEST_BUILD_DIR="${PROJECT_BINARY_DIR}"
  KYTE_TEST_BLOB_SDK="$<TARGET_FILE:kytestore_sdk_cpp>"
  KYTE_TEST_IO_ENGINES="$<BOOL:${KYTE_ENABLE_IO_ENGINE_EXPERIMENTS}>"
  KYTE_TEST_PYTHON="${Python3_EXECUTABLE}" KYTE_TEST_NM="${CMAKE_NM}")
target_link_libraries(kytestore_ut PRIVATE kytestore_sdk_cpp kyte_metastore kyte_rootserver kyte_metaserver kyte_chunkserver
  kyte_local_chunk kyte_admission kyte_server_config kytestore_process_allocator ${CMAKE_DL_LIBS})
if(KYTE_ENABLE_PHOTON)
  target_sources(kytestore_ut PRIVATE lifecycle_recovery_test.cc photon_lifecycle_fs_test.cc
    metrics_test.cc maintenance_scheduler_test.cc membership_test.cc
    recovery_resources_test.cc metadata_recovery_test.cc process_resources_test.cc journal_rotation_test.cc memory_rpc_test.cc
    chunk_journal_test.cc photon_read_snapshot_test.cc photon_chunk_meta_checkpoint_test.cc photon_recovery_test.cc
    chunk_repair_test.cc chunk_scrub_test.cc photon_chain_test.cc aio_owner_audit.cc chunkserver_admin_test.cc photon_admission_test.cc large_io_test.cc
    client_runtime_test.cc client_parallel_test.cc internal_chunk_client_test.cc client_c_test.c sdk_test.cc)
  target_compile_definitions(kytestore_ut PRIVATE KYTE_HAS_PHOTON=1
    KYTE_TEST_CLIENT="$<TARGET_FILE:kytestore_client>")
  set_source_files_properties(photon_chain_test.cc PROPERTIES COMPILE_DEFINITIONS KYTE_AIO_OWNER_AUDIT=1)
  get_filename_component(LIBAIO_LIBRARY_DIR "${LIBAIO_LIBRARY}" DIRECTORY)
  find_path(LIBAIO_INCLUDE_DIR libaio.h HINTS "${LIBAIO_LIBRARY_DIR}/../include" REQUIRED)
  target_include_directories(kytestore_ut PRIVATE "${LIBAIO_INCLUDE_DIR}")
  target_link_options(kytestore_ut PRIVATE -Wl,--wrap=io_submit -Wl,--wrap=io_getevents
    -Wl,--wrap=libaio_pread -Wl,--wrap=libaio_pwrite)
  target_link_libraries(kytestore_ut PRIVATE kyte_file_chunk kytestore_client_core kytestore_client)
  target_link_libraries(kytestore_ut PRIVATE kyte_metrics_proto ${SNAPPY_LIBRARY})
  target_include_directories(kytestore_ut PRIVATE ${SNAPPY_INCLUDE_DIR})
endif()
if(KYTE_ENABLE_SPDK)
  target_sources(kytestore_ut PRIVATE replica_fixture.cc io_metrics_test.cc dma_request_test.cc spdk_chain_test.cc spdk_recovery_test.cc spdk_scale_test.cc large_io_spdk.cc)
  set_property(SOURCE spdk_recovery_test.cc APPEND PROPERTY INCLUDE_DIRECTORIES "${SPDK_ROOT}/include" "${PROJECT_SOURCE_DIR}/src/chunkserver")
  target_compile_definitions(kytestore_ut PRIVATE KYTE_HAS_SPDK=1 KYTE_TEST_SERVER="$<TARGET_FILE:kytestore_chunkserver>" KYTE_TEST_DEMO="$<TARGET_FILE:kyte_chunk_demo>")
  add_dependencies(kytestore_ut kytestore_chunkserver kyte_chunk_demo chunk_tools)
  target_link_libraries(kytestore_ut PRIVATE kyte_spdk)
endif()
add_test(NAME kytestore_ut COMMAND kytestore_ut)
set_tests_properties(kytestore_ut PROPERTIES TIMEOUT 600 LABELS ut)
if(KYTE_ENABLE_FAULT_INJECTION)
  target_sources(kytestore_ut PRIVATE fault_injection_test.cc)
endif()
if(KYTE_ENABLE_FAULT_INJECTION AND KYTE_ENABLE_PHOTON)
  target_sources(kytestore_ut PRIVATE storage_fault_test.cc)
endif()
if(KYTE_ENABLE_FAULT_INJECTION AND KYTE_ENABLE_SPDK)
  target_sources(kytestore_ut PRIVATE spdk_fault_test.cc)
endif()

if(KYTE_ENABLE_IO_ENGINE_EXPERIMENTS)
  target_compile_definitions(kytestore_ut PRIVATE KYTE_HAS_IO_ENGINES=1)
endif()

option(KYTE_TEST_MYSQL_INTEGRATION "Run integration cases against an external test MySQL server" OFF)
if(KYTE_TEST_MYSQL_INTEGRATION)
  if(NOT KYTE_ENABLE_MYSQL)
    message(FATAL_ERROR "MySQL integration cases require KYTE_ENABLE_MYSQL=ON")
  endif()
  if(KYTE_ENABLE_SPDK)
    target_sources(kytestore_ut PRIVATE blob_cluster_test.cc)
    add_dependencies(kytestore_ut kytestore_metaserver)
    target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_METASERVER="$<TARGET_FILE:kytestore_metaserver>")
  endif()
  add_dependencies(kytestore_ut kytestore_rootserver)
  target_compile_definitions(kytestore_ut PRIVATE KYTE_TEST_MYSQL_INTEGRATION=1 KYTE_TEST_ROOTSERVER="$<TARGET_FILE:kytestore_rootserver>")
  target_sources(kytestore_ut PRIVATE mysql_metastore_test.cc mysql_ms_test.cc)
  target_link_options(kytestore_ut PRIVATE -Wl,--wrap=mysql_query)
endif()
