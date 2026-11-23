#include "kyte/chunkserver_config.h"
#include <cassert>
#include <iostream>
#include <map>

namespace kytestore::tests::server_config {
using namespace kyte::v2::local;
class ConfigTest {
 public:
  using Variables=std::map<std::string,std::string,std::less<>>;
  static Result Parse(std::vector<std::string_view> args,ChunkServerConfig& config,
                      const Variables& variables={}) {
    return ChunkServerConfigLoader::Parse(args,config,[&](std::string_view key)->std::optional<std::string> {
      const auto found=variables.find(key); return found==variables.end()?std::nullopt:std::optional(found->second);
    });
  }
  static void Run() {
    ChunkServerConfig c;
    {
      ChunkServerConfig engine;
      assert(Parse({"/disk","0","--io-engine=spdk-aio"},engine).ok());
      assert(ChunkServerConfigLoader::BackendName(engine)=="spdk-aio");
      assert(!Parse({"/disk","0","--io-engine=bogus"},engine).ok());
      assert(!Parse({"nvme://0000:01:00.0","0","--io-engine=spdk-uring","--meta-dir=/meta"},engine).ok());
#ifdef KYTE_HAS_IO_ENGINES
      assert(Parse({"/disk","0","--io-engine=photon-uring"},engine).ok());
      assert(engine.metadata_directory=="/disk" && ChunkServerConfigLoader::BackendName(engine)=="photon-uring");
      engine.address="/another";
      assert(ChunkServerConfigLoader::Validate(engine).ok() && engine.metadata_directory=="/another");
      assert(!Parse({"/disk","0","--io-engine=photon-uring","--meta-dir=/other"},engine).ok());
      assert(!Parse({"/disk","0","--io-engine=spdk-uring","--spdk-aio-interrupts"},engine).ok());
#else
      assert(Parse({"/disk","0","--io-engine=photon-uring"},engine).code==Code::kUnsupported);
#endif
    }
    assert(Parse({"/disk","0"},c).ok());
    assert(c.Maintenance()[MaintenanceTask::ChunkMetaCheckpoint]==60'000'000);
    assert(c.repair.io_mib_per_second==128 && c.Maintenance()[MaintenanceTask::RepairScrub]==10000);
    assert(c.store.stop_writing_capacity_rate==90);
    assert(ChunkServerConfigLoader::AssignOnline(c,"stop_writing_capacity_rate","100",true,true).ok());
    assert(c.store.stop_writing_capacity_rate==100);
    assert(!ChunkServerConfigLoader::AssignOnline(c,"stop_writing_capacity_rate","0",true,true).ok());
    assert(!ChunkServerConfigLoader::AssignOnline(c,"stop_writing_capacity_rate","18446744073709551615",true,true).ok());
    assert(!ChunkServerConfigLoader::AssignOnline(c,"stop_writing_capacity_rate","80",false,true).ok());
    assert(c.spdk.device==SpdkChunkOptions::Device::Aio && c.metadata_directory=="/disk.meta" && c.admin_port==0);
    assert(c.memory_plan.planned_bytes<=c.memory.limit_bytes && c.rpc.max_connections>0);
    assert(c.rpc.admission.max_inflight<=c.rpc.max_connections);
    assert(c.rpc.admission_byte_ceiling==c.rpc.admission.max_inflight_bytes);
    assert(c.metrics.interval_seconds==30 && c.metrics.remote_write_url.empty());
    assert(Parse({"/disk","0","--metrics-interval-seconds=2","--metrics-remote-write-url=http://127.0.0.1:9090/api/v1/write",
      "--metrics-sample-every=1","--metrics-node=node-1","--metrics-cluster=test","--metrics-timeout-ms=100"},c,
      {{"KYTE_METRICS_INTERVAL_SECONDS","invalid"}}).ok());
    assert(c.metrics.interval_seconds==2 && c.metrics.node=="node-1");
    assert(ChunkServerConfigLoader::Describe(c).find("127.0.0.1:9090")==std::string::npos);
    assert(Parse({"/disk","0"},c,{{"KYTE_METRICS_INTERVAL_SECONDS","5"}}).ok());
    assert(c.metrics.interval_seconds==5);
    assert(Parse({"/disk","0","--max-open-handles=7"},c,{{"KYTE_MAX_OPEN_HANDLES","4"}}).ok());
    assert(c.handles.max_open_handles==7);
    assert(Parse({"/disk","0","--metadata-max-records=123","--metadata-memory-mib=8"},c,
      {{"KYTE_METADATA_MAX_RECORDS","99"}}).ok());
    assert(c.metadata.max_records==123 && c.metadata.max_bytes==(8ULL<<20));
    assert(Parse({"/disk","0"},c,{{"KYTE_METADATA_MAX_RECORDS","99"},{"KYTE_METADATA_MEMORY_MIB","4"}}).ok());
    assert(c.metadata.max_records==99 && c.metadata.max_bytes==(4ULL<<20));
    assert(Parse({"/disk","0"},c,{{"KYTE_MAX_OPEN_HANDLES","4"}}).ok() && c.handles.max_open_handles==4);
    const auto defaults=ChunkServerConfigLoader::Describe(c);
    assert(defaults.find("max-connections=")!=defaults.npos && defaults.find("source=derived")!=defaults.npos);
    assert(defaults.find("spdk-memory-mib=")!=defaults.npos);
    assert(Parse({"/disk","10"},c,{{"KYTE_ADMIN_PORT","11"},{"KYTE_CHUNK_META_CHECKPOINT_INTERVAL_US","0"}}).ok());
    assert(c.admin_port==11 && c.chunk_meta_checkpoint.interval_us==0 && c.origins.at("admin-port")==ConfigOrigin::Environment);
    assert(Parse({"/disk","0","--chunk-meta-checkpoint-interval-us=30000000"},c,
                 {{"KYTE_CHUNK_META_CHECKPOINT_INTERVAL_US","15000000"}}).ok());
    assert(c.Maintenance()[MaintenanceTask::ChunkMetaCheckpoint]==30'000'000);
    assert(Parse({"/disk","10","--admin-port=12"},c,{{"KYTE_ADMIN_PORT","bad"}}).ok());
    assert(c.admin_port==12 && c.origins.at("admin-port")==ConfigOrigin::CommandLine);
    assert(!Parse({"/disk","10"},c,{{"KYTE_ADMIN_PORT","bad"}}).ok());
    assert(!Parse({"/disk","10"},c,{{"KYTE_ADMIN_PORT",""}}).ok());
    const std::vector<std::vector<std::string_view>> bad={
      {"/disk","0","--node-config-dir="},{"/disk","0","--heartbeat-interval-seconds=0"},
      {"/disk","0","--heartbeat-interval-seconds=86401"},{"/disk","0","--listen-address=0.0.0.0"},
      {"/disk","0","--advertise-address=0.0.0.0"},{"/disk","0","--advertise-address=bad"},
      {"/disk","0","--scrub-interval-us=999"},{"/disk","0","--scrub-pages=65"},
      {"/disk","0","--repair-source-attempts=0"},{"/disk","0","--repair-source-attempts=9"},
      {"/disk","0","--repair-retry-interval-us=0"},{"/disk","0","--repair-io-mib-per-second=0"},
      {"/disk","0","--metadata-max-records=0"},{"/disk","0","--metadata-max-records=10000001"},
      {"/disk","0","--metadata-memory-mib=0"},{"/disk","0","--metadata-memory-mib=1024"},
      {"/disk","0","--max-open-handles=0"},{"/disk","0","--max-open-handles=65537"},
      {},{"/disk"},{"","0"},{"/disk","-1"},{"/disk","65536"},
      {"/disk","0","--metrics-sample-every=1000001"},{"/disk","0","--metrics-interval-seconds=0"},{"/disk","0","--metrics-interval-seconds=86401"},
      {"/disk","0","--metrics-timeout-ms=0"},{"/disk","0","--metrics-timeout-ms=5001"},
      {"/disk","0","--metrics-remote-write-url=ftp://example/x"},
      {"/disk","0","--metrics-remote-write-url=http://example"},
      {"/disk","0","--metrics-remote-write-url=http://a:b@example/x"},
      {"/disk","0","--metrics-remote-write-url=http://example:65536/x"},
      {"/disk","0","--metrics-remote-write-url=http://:123/x"},
      {"/disk","0","--metrics-remote-write-url=http://[bad]/x"},
      {"/disk","0","--metrics-remote-write-url=http://bad?host/x"},
      {"/disk","0","--metrics-bearer-token-file=/secret"},
      {"/disk","0","--metrics-ca-file=/ca","--metrics-remote-write-url=http://example/x"},
      {"/disk","0","--metrics-cluster="},{"/disk","0","--metrics-node=bad\nnode"},
      {"/disk","0","garbage"},{"/disk","0","--unknown=1"},{"/disk","0","--admin-port"},
      {"/disk","0","--admin-port=1","--admin-port=2"},{"/disk","1","--admin-port=1"},
      {"/disk","0","--backend=bad"},{"/disk","0","--max-qps=18446744073709551616"},
      {"/disk","0","--memory-limit-mib=18446744073709551615"},{"/disk","0","--check-config=maybe"},
      {"/disk","0","--helper-cpus="},{"/disk","0","--helper-cpus=1,1"},{"/disk","0","--helper-cpus=1,"},
      {"/disk","0","--cpu=1024"},{"/disk","0","--numa-node=1024"},{"/disk","0","--avg-target-us=10000"},
      {"/disk","0","--jitter-ratio=5"},{"/disk","0","--max-qps=0"},{"/disk","0","--max-inflight=0"},
      {"/disk","0","--max-inflight-bytes=0"},{"/disk","0","--request-timeout-us=0"},
      {"/disk","0","--chunk-meta-checkpoint-batch-records=0"},{"/disk","0","--chunk-meta-checkpoint-interval-us=86400000001"},
      {"/disk","0","--journal-segment-records=0"},{"/disk","0","--memory-limit-mib=127"},
      {"/disk","0","--memory-limit-mib=128"},{"/disk","0","--runtime-reserve-mib=0"},
      {"/disk","0","--deployment-memory-mib=1024"},{"/disk","0","--tail-cache-mib=1024"},
      {"/disk","0","--max-connections=65536"},{"/disk","0","--max-connections=1","--max-inflight=2"},
      {"/disk","0","--fiber-stack-kib=255"},{"/disk","0","--fiber-stack-kib=257"},{"/disk","0","--fd-reserve=15"},
      {"/disk","0","--namespace=1"},{"/disk","0","--device-mib=64"},{"/disk","0","--backend=file"},
      {"/disk","0","--meta-dir="},{"/disk","0","--spdk-memory-mib=4294967296"},{"/disk","0","--batch-pages=257"},
      {"nvme://0000:01:00.0","0"},{"nvme://0000:01:00.0","0","--meta-dir=/m","--hugepages=false"},
      {"nvme://0000:01:00.0","0","--meta-dir=/m","--spdk-aio-interrupts"},{"uring://disk","0"},
      {"nvme://","0","--meta-dir=/m"},{"nvme://0000:01:20.0","0","--meta-dir=/m"},
      {"nvme://0000:01:00.8","0","--meta-dir=/m"},{"nvme://0000:gg:00.0","0","--meta-dir=/m"}
    };
    for(const auto& args:bad) {
      const auto before=c.address; const auto result=Parse(args,c);
      if(result.ok()) { for(auto arg:args) std::cerr<<arg<<' '; std::abort(); }
      assert(c.address==before); // Rejected parse cannot partially publish configuration.
    }
    for(const auto suffix:{"0","01","","-1","1/2","1?ns=2","4294967295","4294967296"}) {
      const std::string target="nvme://0000:01:00.0/"+std::string(suffix);
      assert(!Parse({target,"0","--meta-dir=/m"},c).ok());
    }
    assert(!Parse({"/img","0"},c,{{"KYTE_BACKEND","file"}}).ok());
    assert(Parse({"/images/archive://disk","0"},c).ok() && c.spdk.device==SpdkChunkOptions::Device::Aio);
    assert(!Parse({"nvme://0000:01:00.0","0","--meta-dir=/m"},c,{{"KYTE_NAMESPACE","2"}}).ok());
    assert(Parse({"nvme://0000:AF:1F.7","0","--meta-dir=/m"},c).ok());
    assert(c.spdk.device==SpdkChunkOptions::Device::Nvme && c.spdk.address=="0000:af:1f.7");
    assert(c.spdk.namespace_id==1 && !c.spdk.no_huge && !c.spdk.format);
    assert(Parse({"/image","0","--format-spdk","--check-config"},c).ok());
    assert(c.metadata_directory=="/image.meta" && c.spdk.format && c.check_only && c.spdk.no_huge);
    assert(c.memory_plan.external_bytes==c.memory.runtime_reserve_bytes+MetricsOptions::kExternalReserveBytes+SpdkOptionsValidator::ReservationBytes(c.spdk));
    assert(c.recovery_io_timeout_us==5'000'000);
    assert(ChunkServerConfigLoader::BackendName(c)=="spdk-aio");
    c.address="/other-image";
    assert(ChunkServerConfigLoader::Validate(c).ok() && c.spdk.address==c.address &&
           c.metadata_directory=="/other-image.meta" && c.origins.at("meta-dir")==ConfigOrigin::Derived);
    assert(Parse({"/image","0","--meta-dir=/chosen"},c).ok());
    c.address="/other-image";
    assert(ChunkServerConfigLoader::Validate(c).ok() && c.metadata_directory=="/chosen" &&
           c.origins.at("meta-dir")==ConfigOrigin::CommandLine);
    assert(Parse({"/image","0","--request-dma-mib=96"},c,
      {{"KYTE_REQUEST_DMA_MIB","64"}}).ok());
    assert(c.spdk.request_dma_mib==96 && ChunkServerConfigLoader::Describe(c).find("request-dma-mib=96 source=command-line")!=std::string::npos);
    const auto too_small=Parse({"/image","0"},c,{{"KYTE_REQUEST_DMA_MIB","64"}});
    assert(too_small.code==Code::kInvalidArgument && too_small.message.find("minimum=65 MiB")!=std::string::npos);
    assert(Parse({"/image","0"},c,{{"KYTE_REQUEST_DMA_MIB","65"}}).ok());
    assert(c.spdk.request_dma_mib==65);
    assert(!c.spdk.aio_interrupts);
    assert(Parse({"/image","0","--spdk-aio-interrupts"},c).ok() && c.spdk.aio_interrupts);
    assert(!ChunkServerConfigLoader::AssignOnline(c,"spdk_aio_interrupts","false",true,true).ok());
    assert(Parse({"/disk","0","--spdk-aio-interrupts"},c).ok());
    assert(Parse({"/image","0","--recovery-io-timeout-us=150000"},c).ok());
    assert(c.recovery_io_timeout_us==150000);
    assert(!ChunkServerConfigLoader::AssignOnline(c,"recovery_io_timeout_us","10",true,true).ok());
    assert(Parse({"/disk","0","--recovery-io-timeout-us=1000"},c).ok());
    assert(!Parse({"/image","0","--recovery-io-timeout-us=0"},c).ok());
    assert(!Parse({"/image","0","--recovery-io-timeout-us=60000001"},c).ok());
    assert(!Parse({"/image","0","--request-dma-mib=0"},c).ok());
    assert(!Parse({"/image","0","--request-dma-mib=257"},c).ok());
    assert(!Parse({"/image","0","--request-dma-mib=4294967296"},c).ok());
    assert(!Parse({"/disk","0","--request-dma-mib=8"},c).ok());
    assert(!Parse({"/image","0","--spdk-chunk-mib=96","--request-dma-mib=64"},c).ok());
    assert(Parse({"/image","0","--spdk-chunk-mib=96","--request-dma-mib=65"},c).ok());
    assert(Parse({"nvme://0000:01:00.0/2","1234","--meta-dir=/metadata","--hugepages=true",
      "--format-spdk=false","--no-dma-cache=1","--batch-pages=8","--io-depth=16",
      "--idle-poll-us=1","--spdk-memory-mib=128","--spdk-chunk-mib=16","--memory-limit-mib=2048",
      "--max-open-handles=3","--runtime-reserve-mib=32","--working-headroom-mib=32","--rss-headroom-mib=128","--deployment-memory-mib=4096",
      "--tail-cache-mib=8","--max-connections=16","--max-inflight=8","--max-inflight-bytes=134225920",
      "--max-qps=1000","--sample-window-us=100000",
      "--request-timeout-us=123456","--rejected-drain-timeout-us=23456","--admin-max-connections=2",
      "--chunk-meta-checkpoint-batch-records=8","--journal-segment-records=4","--fiber-stack-kib=512","--fd-reserve=32",
      "--cpu=0","--helper-cpus=1,2","--numa-node=0","--check-config=false"},c).ok());
    assert(c.handles.max_open_handles==3 && c.spdk.handles.max_open_handles==3);
    assert(c.spdk.namespace_id==2 && c.spdk.numa_node==0 && !c.spdk.cache_dma_buffers && !c.spdk.no_huge && !c.spdk.format);
    assert(c.rpc.max_connections==16 && c.rpc.admission.max_inflight==8 && c.fiber_stack_bytes==(512ULL<<10));
    assert(c.placement.helper_cpus==std::vector<unsigned>({1,2}));
    assert(ChunkServerConfigLoader::Describe(c).find("helper-cpus=1,2 source=command-line")!=std::string::npos);
    assert(Parse({"/disk","0","--spdk-chunk-mib=32","--check-config=1"},c).ok());
    assert(c.spdk.chunk_bytes==(32ULL<<20));
    assert(Parse({"/disk","0","--metrics-sample-every=0"},c).ok() && c.rpc.metrics_sample_every==0);
    assert(Parse({"/disk","0","--metrics-remote-write-url=http://[::1]:9090/api/v1/write"},c).ok());
    assert(Parse({"/disk","0","--metrics-remote-write-url=https://example/api/v1/write", "--metrics-ca-file=/ca", "--metrics-bearer-token-file=/token"},c).ok());
    assert(ChunkServerConfigLoader::Usage().find("--admin-port=VALUE")!=std::string::npos);
    SpdkChunkOptions invalid; invalid.device=SpdkChunkOptions::Device::Aio; invalid.address="/image";
    assert(SpdkOptionsValidator::Validate(invalid).code==Code::kInvalidArgument);
    invalid.disk_id=std::string(32,'a'); assert(SpdkOptionsValidator::Validate(invalid).ok());
    invalid.numa_node=-2; assert(!SpdkOptionsValidator::Validate(invalid).ok());
    invalid={}; invalid.device_bytes=uint64_t(INT64_MAX); assert(!SpdkOptionsValidator::Validate(invalid).ok());
  }
};
int Entry(int,char**) { ConfigTest::Run(); std::cout<<"PASS unified configuration, precedence, transactional rejection, resource relationships and backend scope\n"; return 0; }
}
