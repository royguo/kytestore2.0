UT_ACCEPTANCE_CASE(aliyun_mini_cluster, Basic, true)
#ifdef KYTE_TEST_MINI_CLUSTER_DRIVER
UT_ACCEPTANCE_CASE(mini_cluster_io, Basic, false)
#endif
UT_BASIC_CASE(blob_sdk, Basic)
UT_BASIC_CASE(blob_read_map, Basic)
UT_BASIC_CASE(blob_read_planner, Basic)
UT_BASIC_CASE(blob_recovery_read_planner, Basic)
UT_BASIC_CASE(chunk_rpc_queue, Basic)
UT_BASIC_CASE(stripe_encoder, Basic)
UT_BASIC_CASE(metaserver_api, Basic)
UT_BASIC_CASE(metaserver_service, Basic)
UT_BASIC_CASE(meta_rpc_receipt, Basic)
UT_BASIC_CASE(metaserver_placement, Basic)
UT_BASIC_CASE(metaserver_replica_health, Basic)
UT_BASIC_CASE(metastore, Basic)
#ifdef KYTE_TEST_POSTGRES_DRIVER
UT_BASIC_CASE(postgres_commit_fault, Basic)
UT_BASIC_CASE(root_membership_fault, Basic)
#endif
UT_BASIC_CASE(root_wire, Basic)
UT_BASIC_CASE(control_endpoint_pool, Basic)
UT_BASIC_CASE(control_listener, Basic)
#ifdef KYTE_TEST_MYSQL_INTEGRATION
UT_CASE(mysql_metastore, Basic)
UT_CASE(mysql_metastore_driver, Helper)
UT_CASE(mysql_ms, Basic)
UT_CASE(mysql_ms_driver, Helper)
#ifdef KYTE_HAS_SPDK
UT_ACCEPTANCE_CASE(blob_cluster, Basic, false)
#endif
#endif
#ifdef KYTE_TEST_POSTGRES_INTEGRATION
UT_ACCEPTANCE_CASE(rootserver_process, Basic, false)
UT_CASE(postgres_metastore, Basic)
UT_CASE(postgres_metastore_driver, Helper)
#ifdef KYTE_HAS_SPDK
UT_ACCEPTANCE_CASE(postgres_blob_cluster, Basic, false)
UT_ACCEPTANCE_CASE(postgres_disk_policy, Basic, false)
UT_ACCEPTANCE_CASE(operator_tools, Basic, false)
UT_ACCEPTANCE_CASE(process_dashboard, Basic, false)
#endif
#endif
#if defined(KYTE_HAS_SPDK) && (defined(KYTE_TEST_POSTGRES_INTEGRATION) || defined(KYTE_TEST_MYSQL_INTEGRATION))
UT_CASE(blob_cluster_driver, Helper)
#endif
UT_BASIC_CASE(lifecycle, Basic)
UT_BASIC_CASE(memory, Basic)
UT_BASIC_CASE(memory_budget, Basic)
UT_BASIC_CASE(log, Basic)
UT_BASIC_CASE(dashboard_log, Directory)
UT_BASIC_CASE(common_util, Basic)
UT_BASIC_CASE(crc32c, Basic)
UT_BASIC_CASE(ec_repair, Basic)
UT_BASIC_CASE(localkv, Basic)
UT_BASIC_CASE(metadata, Basic)
UT_BASIC_CASE(local_chunk, Basic)
UT_BASIC_CASE(spdk_shutdown, Basic)
UT_BASIC_CASE(admission, Basic)
UT_BASIC_CASE(server_config, Basic)
UT_BASIC_CASE(startup_settings, Directory)
UT_CASE(configured_sdk_probe, Helper)
#ifdef KYTE_HAS_PHOTON
UT_CASE(chunk_repair, Directory)
UT_CASE(chunk_scrub, Directory)
UT_CASE(lifecycle_recovery, Directory)
UT_CASE(photon_lifecycle_fs, Directory)
UT_BASIC_CASE(journal_replay_fault, Basic)
UT_CASE(chunk_journal, Directory)
UT_CASE(journal_rotation, Directory)
UT_BASIC_CASE(photon_read_snapshot, Basic)
UT_CASE(photon_chunk_meta_checkpoint, Directory)
UT_CASE(photon_recovery, Directory)
UT_CASE(recovery_resources, Directory)
UT_CASE(metadata_recovery, Directory)
UT_CASE(process_resources, Directory)
UT_CASE(memory_rpc, Directory)
UT_CASE(photon_chain, Directory)
UT_BASIC_CASE(chunkserver_admin, Basic)
UT_CASE(metrics, Directory)
UT_BASIC_CASE(maintenance_scheduler, Basic)
UT_CASE(membership, Directory)
UT_BASIC_CASE(photon_admission, Basic)
UT_CASE(large_io, Directory)
#ifdef KYTE_META_SQL
UT_BASIC_CASE(meta_control_disks, Basic)
#endif
UT_BASIC_CASE(blob_io_fault, Basic)
UT_BASIC_CASE(client_runtime, Basic)
UT_BASIC_CASE(sdk_worker_shutdown, Basic)
UT_BASIC_CASE(client_parallel, Basic)
UT_BASIC_CASE(client_metrics, Basic)
UT_CASE(internal_chunk_client, Directory)
UT_CASE(client_c, Helper)
UT_CASE(sdk, Helper)
#endif
#ifdef KYTE_HAS_SPDK
UT_ACCEPTANCE_CASE(metrics_process, Basic, false)
UT_ACCEPTANCE_CASE(client_process, Basic, false)
UT_ACCEPTANCE_CASE(aio_demo_process, Basic, false)
UT_ACCEPTANCE_CASE(module_boundaries, Basic, false)
UT_ACCEPTANCE_CASE(package_contract, Basic, false)
UT_ACCEPTANCE_CASE(startup_process, Basic, false)
UT_CASE(io_metrics, Basic)
UT_CASE(dma_request, Basic)
UT_CASE(dma_request_uncached, Basic)
UT_CASE(spdk_chain, Basic)
UT_CASE(spdk_scale, Basic)
UT_CASE(large_io_spdk, Directory)
UT_ACCEPTANCE_CASE(replica_repair_process, Directory, false)
UT_CASE(replica_target, Helper)
UT_CASE(replica_control, Helper)
UT_CASE(spdk_recovery, Helper)
UT_CASE(spdk_recovery_process, Basic)
#ifdef KYTE_HAS_IO_ENGINES
UT_ACCEPTANCE_CASE(io_engine_process, Basic, false)
#endif
UT_ACCEPTANCE_CASE(spdk_client_process, Basic, false)
UT_ACCEPTANCE_CASE(chunk_tools_process, Basic, false)
#endif
#ifdef KYTE_ENABLE_FAULT_INJECTION
UT_BASIC_CASE(fault_injection, Basic)
#endif
#if defined(KYTE_ENABLE_FAULT_INJECTION) && defined(KYTE_HAS_PHOTON)
UT_CASE(storage_fault, Directory)
#endif
#if defined(KYTE_ENABLE_FAULT_INJECTION) && defined(KYTE_HAS_SPDK)
UT_CASE(spdk_fault, Basic)
#endif
