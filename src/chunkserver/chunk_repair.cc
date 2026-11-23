#include "kyte/chunk_repair.h"
#include "kyte/ec_repair.h"
#include "kyte/protocol/chunk_header.h"
#include "kytestore/fault_injection.h"
#include "kytestore/log.h"
#include <cstring>

namespace kyte::v2::local {

class ChunkRepairer::Sources {
 public:
  explicit Sources(RepairBandwidth& budget) : budget_(budget) {}
  Result Open(ReplicaClient& client,const RepairTopology& topology,uint64_t logical_id,IoDeadline deadline) {
    kytestore::tracing::StageTimer source(IoStage::RepairSource);
    const bool ec=topology.options.replica_type==kytestore::ReplicaType::Ec6_3;
    EcRepair::Shards shards{};
    std::array<bool,EcRepair::kTotal> used{};
    Result failure{Code::kUnavailable,"insufficient matching repair sources"};
    // A mirror of the required shard needs one transport stream. Try it before
    // opening the six independent views needed for matrix reconstruction.
    if(ec) {
      for(const auto& location:topology.sources) {
        if(location.shard!=topology.options.ec_shard_index) continue;
        auto result=OpenOne(client,topology,location,0,deadline);
        if(result.ok()) { count_=1; return {}; }
        failure=std::move(result);
      }
    }
    for(const auto& location:topology.sources) {
      if(!ec && (location.chunk_id!=logical_id || location.shard!=KYTESTORE_NO_EC_SHARD))
        return {Code::kInvalidArgument,"invalid mirror source identity or shard"};
      if(ec) {
        if(location.shard>=EcRepair::kTotal) return {Code::kInvalidArgument,"invalid EC source shard"};
        if(location.shard==topology.options.ec_shard_index || used[location.shard]) continue;
      }
      auto result=OpenOne(client,topology,location,count_,deadline);
      if(!result.ok()) { failure=std::move(result); continue; }
      if(!ec) { count_=1; return {}; }
      used[location.shard]=true;
      shards[count_++]=location.shard;
      if(count_==EcRepair::kData) {
        if(!codec_.Prepare(shards,topology.options.ec_shard_index))
          return {Code::kInvalidArgument,"singular EC repair matrix"};
        return {};
      }
    }
    return failure;
  }
  void Close() noexcept { for(auto& reader:readers_) reader.reset(); }
  Result Read(uint64_t offset,ChunkBuffer& buffer,void (*yield)(),IoDeadline deadline) {
    kytestore::tracing::StageTimer source(IoStage::RepairSource);
    constexpr size_t pages_per_rpc=RepairBandwidth::kQuantum/kPageBytes;
    for(size_t first=0;first<buffer.page_count;first+=pages_per_rpc) {
      const auto pages=std::min(pages_per_rpc,buffer.page_count-first);
      size_t bytes=0;
      for(size_t i=0;i<pages;++i) {
        const auto payload=buffer.Payload(first+i);
        iov_[i]={const_cast<char*>(payload.data()),payload.size()};
        bytes+=payload.size();
      }
      if(count_==1) {
        auto result=ReadOne(0,offset,{iov_.data(),pages},deadline);
        if(!result.ok()) return result;
      } else {
        scratch_.resize(bytes);
        const iovec input{scratch_.data(),bytes};
        for(size_t source=0;source<count_;++source) {
          auto result=ReadOne(source,offset,{&input,1},deadline);
          if(!result.ok()) return result;
          size_t pos=0;
          for(size_t i=0;i<pages;++i) {
            auto* out=static_cast<uint8_t*>(iov_[i].iov_base);
            if(!source) std::memset(out,0,iov_[i].iov_len);
            codec_.Accumulate(source,scratch_.data()+pos,out,iov_[i].iov_len);
            pos+=iov_[i].iov_len;
          }
          if(yield) yield();
        }
      }
      offset+=bytes;
    }
    return {};
  }
 private:
  static Result SourceError(Result result,const ReplicaLocation& source,uint64_t opened_uid=0) {
    result.message+="; source="+source.host+" port="+std::to_string(source.port)+" chunk="+std::to_string(source.chunk_id);
    if(opened_uid) result.message+=" uid="+std::to_string(opened_uid);
    if(source.shard!=KYTESTORE_NO_EC_SHARD) result.message+=" shard="+std::to_string(source.shard);
    return result;
  }
  Result OpenOne(ReplicaClient& client,const RepairTopology& topology,const ReplicaLocation& location,size_t slot,IoDeadline deadline) {
    if(deadline.Expired()) return IoDeadline::Rejected();
    std::unique_ptr<ReplicaReader> reader;
    auto result=client.Open(location,reader,deadline);
    if(!result.ok()) return SourceError(std::move(result),location);
    if(!reader) return {Code::kInternal,"missing source view"};
    const auto& d=reader->descriptor;
    if((d.seal_revision!=topology.revision) || !d.unique_id || d.length!=topology.length || d.disposition!=topology.final_state || d.readable_end!=d.length ||
       d.seal_time!=topology.seal_time || d.options.replica_type!=topology.options.replica_type ||
       d.options.ec_shard_index!=location.shard || d.options.capacity!=topology.options.capacity)
      return SourceError({Code::kConflict,"source differs from authoritative descriptor"},location,d.unique_id);
    readers_[slot]=std::move(reader);
    locations_[slot]=&location;
    return {};
  }
  Result ReadOne(size_t slot,uint64_t offset,std::span<const iovec> buffers,IoDeadline deadline) {
    size_t bytes=0;
    for(const auto& b:buffers) bytes+=b.iov_len;
    auto result=budget_.Acquire(RepairTraffic::Receive,bytes,deadline);
    if(result.ok()) result=readers_[slot]->Read(offset,buffers,deadline);
    if(!result.ok()) return SourceError(std::move(result),*locations_[slot],readers_[slot]->descriptor.unique_id);
    return result;
  }
  std::array<const ReplicaLocation*,EcRepair::kData> locations_{};
  std::array<std::unique_ptr<ReplicaReader>,EcRepair::kData> readers_;
  RepairBandwidth& budget_;
  size_t count_=0;
  EcRepair codec_;
  std::vector<uint8_t> scratch_;
  std::array<iovec,RepairBandwidth::kQuantum/kPageBytes> iov_;
};

Result ChunkRepairer::PageSequence(uint64_t id,const ChunkState& state,uint64_t first,uint64_t end,uint64_t& sequence,
                                   std::span<const DiscardedPages> discarded,IoDeadline deadline) {
  Result result;
  auto neighbor=[&](uint64_t index,uint64_t& sn) -> Result {
    auto checked=store_.bandwidth_.Acquire(RepairTraffic::Verify,kPageBytes,deadline);
    PageBuffer page;
    if(checked.ok()) checked=store_.fs_.AcquirePages(1,page);
    if(checked.ok()) checked=store_.fs_.ReadPages(state.Object(id),index,page.pages(),nullptr,store_.fs_.RecoveryIoDeadline(deadline));
    if(!checked.ok()) return checked;
    const size_t used=std::min<uint64_t>(kPayloadBytes,state.length-index*kPayloadBytes);
    checked=ChunkFormat::ValidateLogicalPage(*page.data,id,state,index,used);
    if(checked.ok()) sn=ChunkFormat::WriteSeqSn(*page.data);
    return checked;
  };
  // A partial repair may border a known bad page or an authoritative hole.
  // Select the nearest trustworthy sequence on either side without reading either.
  auto skip=[&](const auto& ranges) {
    for(auto it=ranges.rbegin();it!=ranges.rend();++it)
      if(it->first<first && first-it->first<=it->count) first=it->first;
    for(const auto& r:ranges)
      if(r.first<=end && end-r.first<r.count) end=r.first+r.count;
  };
  for(;;) {
    const auto before=first,after=end;
    skip(discarded);
    if(state.damage) skip(std::span(state.damage->pages).first(state.damage->count));
    if(first==before && end==after) break;
  }
  uint64_t left=0,right=0;
  if(first) { result=neighbor(first-1,left); if(!result.ok()) return result; }
  if(end<ChunkFormat::DataPages(state.length)) { result=neighbor(end,right); if(!result.ok()) return result; }
  if(right && left>right) return {Code::kInvalidPage,"decreasing sequence outside repair range"};
  sequence=left?left:right;
  return sequence?Result{}:store_.fs_.NextWriteSeqSn(sequence);
}

Result ChunkRepairer::Transfer(const ChunkRepairRequest& request,const ChunkState& dest,Sources& sources,
                              uint64_t begin,uint64_t end,uint64_t sequence,ChunkRepairResult& output,IoDeadline deadline,std::span<const DiscardedPages> discarded,const ChunkState* prefix) {
  const auto key=dest.Object(request.chunk_id);
  auto& fs=store_.fs_;

  uint32_t expected_crc=0,actual_crc=0;

  auto local_failure=[&](Result result) {
    if(request.kind==RepairKind::Pages && fs.DeviceFailure(result.code))
      return store_.ClassifyFailure(request.chunk_id,dest,std::move(result));
    return result;
  };
  for(const bool verify:{false,true}) {
    auto ranges=discarded;
    for(uint64_t offset=begin;offset<end;) {
      if(deadline.Expired()) return IoDeadline::Rejected();
      if(store_.IsFenced()) return {Code::kJournalUnavailable,"journal failed during repair"};
      while(!ranges.empty() && (ranges.front().first+ranges.front().count)*kPayloadBytes<=offset) ranges=ranges.subspan(1);
      const bool hole=!ranges.empty() && ranges.front().first*kPayloadBytes<=offset;
      auto boundary=end;
      if(!ranges.empty()) boundary=std::min(end,(ranges.front().first+(hole?ranges.front().count:0))*kPayloadBytes);
      if(hole && !verify) { offset=boundary; continue; }
      const size_t window=store_.repair_options_.window_pages*kPayloadBytes;
      const auto bytes=size_t(std::min<uint64_t>(boundary-offset,window));
      ChunkBuffer buffer;
      KYTE_FAULT_RETURN("repair.window_buffer");
      auto result=fs.AcquireBuffer(offset,bytes,buffer);
      if(!result.ok()) return result;
      if(!verify) {
        result=sources.Read(offset,buffer,store_.cooperative_yield_,deadline);
        if(!result.ok()) {
          result.message+="; source window offset="+std::to_string(offset)+" bytes="+std::to_string(bytes);
          return result;
        }
      }
      if(prefix && !verify && offset==begin && prefix->length%kPayloadBytes) {
        const auto used=prefix->length%kPayloadBytes;
        PageBuffer original;
        result=store_.bandwidth_.Acquire(RepairTraffic::Verify,kPageBytes,deadline);
        if(result.ok()) result=fs.AcquirePages(1,original);
        if(result.ok()) result=fs.ReadPages(key,begin/kPayloadBytes,original.pages(),nullptr,fs.RecoveryIoDeadline(deadline));
        if(!result.ok()) return result;
        result=ChunkFormat::ValidateReadOnlyPage(*original.data,request.chunk_id,prefix->unique_id,begin/kPayloadBytes,used);
        if(!result.ok() || std::memcmp(original.data->data()+kHeaderBytes,buffer.Payload(0).data(),used)!=0)
          return store_.Fence(request.chunk_id,*prefix,{Code::kCorruption,"repair source disagrees with shared tail prefix"},
                              ChunkStatus::BrokenReadOnly,begin,UINT64_MAX,UnknownRange);
      }
      for(size_t i=0;i<buffer.page_count;) {
        if(deadline.Expired()) return IoDeadline::Rejected();
        const size_t count=std::min({RepairBandwidth::kQuantum/kPageBytes,fs.BoundedBatchPages(),buffer.block_pages-i%buffer.block_pages,buffer.page_count-i});
        result=store_.bandwidth_.Acquire(verify?RepairTraffic::Verify:RepairTraffic::Write,count*kPageBytes,deadline);
        if(!result.ok()) return result;
        std::span<Page> pages{&buffer.MutableAt(i),count};
        const auto index=offset/kPayloadBytes+i;
        if(verify) {
          result=fs.ReadPages(key,index,pages,nullptr,fs.RecoveryIoDeadline(deadline));
          if(!result.ok()) return local_failure(std::move(result));
        }
        for(size_t j=0;j<count;++j) {
          auto payload=buffer.Payload(i+j);
          if(hole) {
            if(!ChunkFormat::ZeroPage(pages[j])) return {Code::kCorruption,"discarded target page is nonzero"};
            continue;
          }
          if(verify) {
            result=ChunkFormat::ValidatePage(pages[j],request.chunk_id,dest.unique_id,index+j,payload.size());
            if(!result.ok()) return result;
            if(ChunkFormat::WriteSeqSn(pages[j])!=sequence) return {Code::kInvalidPage,"unexpected repaired page sequence"};
            actual_crc=ExtendCrc32c(actual_crc,payload);
          } else {
            expected_crc=ExtendCrc32c(expected_crc,payload);
#ifdef KYTE_ENABLE_FAULT_INJECTION
            // Corrupt a private staging byte before its local page CRC is generated.
            // Only the independent source-vs-readback check can detect this case.
            Code injected;
            if(request.kind!=RepairKind::Pages && kytestore::fault::Inject("repair.staged_payload_corrupt",injected))
              pages[j][kHeaderBytes]^=std::byte{1};
#endif
            std::fill(pages[j].begin()+kHeaderBytes+payload.size(),pages[j].end(),std::byte{});
            ChunkFormat::EncodePage(request.chunk_id,dest.unique_id,index+j,payload.size(),sequence,pages[j]);
          }
        }
        if(!verify) {
          if(request.kind==RepairKind::Pages) {
            // Source reads and bandwidth waits can yield to a new local damage report.
            result=CheckPageRepairTarget(request.chunk_id,dest);
            if(!result.ok()) return result;
          }
          result=fs.WritePages(key,index,pages,nullptr,fs.RecoveryIoDeadline(deadline));
          if(!result.ok()) return local_failure(std::move(result));
        }
        i+=count;
      }
      offset+=bytes;
      if(store_.cooperative_yield_) store_.cooperative_yield_();
    }
    if(!verify) {
      sources.Close();
      const bool seal=request.kind!=RepairKind::Pages && dest.status==ChunkStatus::Sealed;
      auto result=store_.bandwidth_.Acquire(RepairTraffic::Write,seal?kPageBytes:0,deadline);
      if(result.ok()) result=seal?fs.Seal(key,dest.length,dest.seal_time,dest.unique_id):fs.SyncCreated(key);
      if(!result.ok()) return local_failure(std::move(result));
    }
  }
  if(actual_crc!=expected_crc) return {Code::kCrcFailed,"repair readback differs from source payload"};
  output.verified_bytes=end-begin;
  return {};
}
Result ChunkRepairer::ResolveTopology(uint64_t id,RepairTopology& plan,IoDeadline deadline) {
  return topology_.Resolve(id,plan,deadline.Capped(kytestore::client::ClientOptions::kDefaultTimeoutUs));
}
Result ChunkRepairer::Run(const ChunkRepairRequest& req,const ChunkState& old,ChunkRepairResult& out,IoDeadline deadline) {
  const bool install=req.kind==RepairKind::InstallReplica;
  const bool whole=req.kind!=RepairKind::Pages;
  if(whole ? (req.first_page || req.page_count) : (!req.page_count || old.status!=ChunkStatus::BrokenReadOnly))
    return {Code::kInvalidArgument,"whole repair takes no range; page repair requires a readable damaged chunk and a range"};
  const bool suffix=req.kind==RepairKind::MissingTail;
  if(suffix && (!old.target.revision || old.status!=ChunkStatus::BrokenReadOnly || !old.damage ||
      old.damage->reasons!=MissingSuffix || old.length>=old.target.size || old.ReadableEnd()!=old.length))
    return {Code::kConflict,"suffix repair requires a sealed target and a trusted prefix"};
  DamageInfo remaining;
  if(!whole) {
    const auto pages=ChunkFormat::DataPages(old.length);
    if(req.first_page>=pages || req.page_count>pages-req.first_page)
      return {Code::kOutOfRange,"page repair is outside local EOF"};
    if(old.recheck_pending) return {Code::kBusy,"local recovery recheck pending on page repair target"};
    if(!old.WasSealed() || !old.damage || old.damage->reasons!=PageChecksum)
      return {Code::kConflict,"page repair requires a sealed replica with recorded checksum damage"};
    remaining=*old.damage;
    auto checked=remaining.RemovePages({req.first_page,req.page_count});
    if(!checked.ok()) return checked;
  }
  RepairTopology topology;
  auto result=ResolveTopology(req.chunk_id,topology,deadline);
  if(!result.ok()) return result;
  if(!topology.revision || !topology.options.ValidProfile() || !topology.ValidDiscardRanges() ||
     !ChunkFormat::ValidExtent(topology.options.capacity,topology.length))
    return {Code::kConflict,"invalid repair revision, geometry or discard plan"};
  if(topology.final_state!=ChunkStatus::Sealed) return {Code::kConflict,"repair awaits an authoritative seal"};
  if(old.target.revision && (old.target.revision!=topology.revision || old.target.size!=topology.length ||
     old.target.time!=topology.seal_time)) return {Code::kConflict,"seal decision differs from repair topology"};
  if(!install && (old.options.replica_type!=topology.options.replica_type ||
     old.options.ec_shard_index!=topology.options.ec_shard_index || old.options.capacity!=topology.options.capacity))
    return {Code::kConflict,"repair geometry differs from the selected instance"};
  if(!whole) {
    if(topology.length!=old.length) return {Code::kOutOfRange,"page repair requires matching EOF"};
    for(const auto& r:topology.discarded) {
      if(r.first<req.first_page+req.page_count && req.first_page<r.first+r.count)
        return {Code::kConflict,"page repair intersects an authoritative discard range"};
    }
  }
  Sources sources(store_.bandwidth_);
  result=sources.Open(peers_,topology,req.chunk_id,deadline);
  if(!result.ok()) return result;
  if(deadline.Expired()) return IoDeadline::Rejected();
  if(suffix) return CompleteTail(req,old,topology,sources,out,deadline);
  return whole?ReplaceChunk(req,old,topology,sources,out,deadline):RepairPages(req,old,remaining,topology,sources,out,deadline);
}

Result ChunkRepairer::CompleteTail(const ChunkRepairRequest& req,const ChunkState& old,const RepairTopology& topology,
                                   Sources& sources,ChunkRepairResult& out,IoDeadline deadline) {
  auto& fs=store_.fs_;
  ChunkState dest=old;
  dest.length=topology.length; dest.seal_time=topology.seal_time;
  dest.SetStatus(ChunkStatus::Sealed);
  dest.recheck_pending=false; dest.ClearPendingWrite();
  dest.recovery_flags&=~kytestore::client::kWriteRecoveryRequired;
  dest.damage.reset();
  const uint64_t first=old.length/kPayloadBytes;
  // Discarded ranges may contain abandoned physical pages. A fresh replacement
  // gives them zero backing without modifying a prefix currently served to readers.
  for(const auto& r:topology.discarded) if(r.first+r.count>first)
    return ReplaceChunk(req,old,topology,sources,out,deadline);
  auto result=fs.EnsureLength(old.Object(req.chunk_id),dest.length);
  uint64_t sn=0;
  if(result.ok()) result=PageSequence(req.chunk_id,old,first,ChunkFormat::DataPages(old.length),sn,topology.discarded,deadline);
  if(!result.ok()) return result;
  const auto key=old.Object(req.chunk_id);
  store_.DropTail(req.chunk_id);
  auto& readers=store_.active_reads_[key];
  readers.overwriting=true;
  if(readers.count) readers.overlapped=true;
  struct Guard {
    LocalChunkStore& store; ChunkObjectKey key; LocalChunkStore::Readers& readers;
    ~Guard(){ readers.overwriting=false; if(!readers.count) store.active_reads_.erase(key); }
  } guard{store_,key,readers};
  result=Transfer(req,dest,sources,first*kPayloadBytes,dest.length,sn,out,deadline,topology.discarded,&old);
  if(!result.ok()) return result;
  RecoveryStats stats; bool retryable=false;
  ChunkState inspected=dest;
  result=fs.InspectChunk(req.chunk_id,inspected,stats,retryable);
  if(!result.ok()) return result;
  if(inspected.status!=ChunkStatus::Sealed || inspected.length!=dest.length)
    return {Code::kCorruption,"suffix footer or structure failed verification"};
  RepairTopology plan;
  result=ResolveTopology(req.chunk_id,plan,deadline);
  if(!result.ok()) return result;
  ChunkState current;
  if(!topology.SameTarget(plan) || !store_.GetState(req.chunk_id,current).ok() ||
     current.unique_id!=old.unique_id || current.chunk_journal_sn!=old.chunk_journal_sn ||
     current.damage!=old.damage || deadline.Expired()) return {Code::kConflict,"suffix repair target changed"};
  store_.publishing_repair_=true;
  struct Publish {bool& active; ~Publish(){active=false;}} publish{store_.publishing_repair_};
  result=store_.PersistState(req.chunk_id,dest);
  if(result.ok()) result=store_.PutState(req.chunk_id,dest);
  if(!result.ok()) return result;
  store_.fenced_.erase(req.chunk_id);
  out.unique_id=dest.unique_id; out.published=true;
  return {};
}
Result ChunkRepairer::CheckPageRepairTarget(uint64_t id,const ChunkState& selected) const {
  if(store_.IsFenced()) return {Code::kJournalUnavailable,"journal failed during page repair"};
  ChunkState current;
  auto result=store_.GetState(id,current);
  if(!result.ok()) return result;
  if(store_.marking_.contains(id) || current.unique_id!=selected.unique_id || current.status!=selected.status ||
     current.length!=selected.length || current.chunk_journal_sn!=selected.chunk_journal_sn || current.damage!=selected.damage)
    return {Code::kConflict,"target or recorded damage changed during page repair"};
  return {};
}
Result ChunkRepairer::RepairPages(const ChunkRepairRequest& req,const ChunkState& old,const DamageInfo& remaining,const RepairTopology& topology,Sources& sources,
                                  ChunkRepairResult& out,IoDeadline deadline) {
  auto& fs=store_.fs_;
  ChunkState identity=old;
  RecoveryStats stats;
  bool retryable=false;
  auto result=store_.bandwidth_.Acquire(RepairTraffic::Verify,kPageBytes,deadline);
  if(result.ok()) result=fs.InspectChunk(req.chunk_id,identity,stats,retryable);
  if(!result.ok() || identity.status!=ChunkStatus::BrokenReadOnly)
    return result.ok()?Result{Code::kChunkBroken,"page repair requires verified physical identity"}:result;
  uint64_t sn=0;
  result=PageSequence(req.chunk_id,old,req.first_page,req.first_page+req.page_count,sn,topology.discarded,deadline);
  if(!result.ok()) return store_.ClassifyFailure(req.chunk_id,old,std::move(result));
  store_.DropTail(req.chunk_id);
  const auto key=old.Object(req.chunk_id);
  auto& readers=store_.active_reads_[key];
  readers.overwriting=true;
  if(readers.count) readers.overlapped=true;
  struct Overwrite {
    LocalChunkStore& store; ChunkObjectKey key; LocalChunkStore::Readers& readers;
    ~Overwrite() { readers.overwriting=false; if(!readers.count) store.active_reads_.erase(key); }
  } overwrite{store_,key,readers};
  const uint64_t end=std::min(old.length,(req.first_page+req.page_count)*kPayloadBytes);
  result=Transfer(req,old,sources,req.first_page*kPayloadBytes,end,sn,out,deadline);
  store_.DropTail(req.chunk_id);
  if(!result.ok()) return result;
  result=CheckPageRepairTarget(req.chunk_id,old);
  if(!result.ok()) return result;
  out.unique_id=old.unique_id;
  ChunkState current=old;
  if(remaining.count) current.damage=std::make_shared<const DamageInfo>(remaining);
  else {
    current.SetStatus(ChunkStatus::Sealed);
    current.damage.reset();
    result=VerifySealed(req.chunk_id,current,topology,deadline);
    if(!result.ok()) return result;
    current.target={topology.revision,topology.length,topology.seal_time};
  }
  RepairTopology fresh;
  result=ResolveTopology(req.chunk_id,fresh,deadline);
  if(!result.ok()) return result;
  result=CheckPageRepairTarget(req.chunk_id,old);
  if(!result.ok()) return result;
  if(!topology.SameTarget(fresh) || deadline.Expired())
    return {Code::kConflict,"target or authority changed during page verification"};
  store_.publishing_repair_=true;
  struct Publish { bool& active; ~Publish(){active=false;} } publish{store_.publishing_repair_};
  result=store_.PersistState(req.chunk_id,current);
  if(result.ok()) result=store_.PutState(req.chunk_id,current);
  if(result.ok()) {
    store_.fenced_.erase(req.chunk_id);
    out.published=!remaining.count;
  }
  return result;
}

Result ChunkRepairer::VerifySealed(uint64_t id,const ChunkState& state,const RepairTopology& topology,IoDeadline deadline) {
  auto& fs=store_.fs_;
  RecoveryStats stats;
  ChunkState inspected=state;
  bool retry=false;
  auto result=store_.bandwidth_.Acquire(RepairTraffic::Verify,2*kPageBytes,deadline);
  if(result.ok()) result=fs.InspectChunk(id,inspected,stats,retry);
  if(!result.ok()) return result;
  if(inspected.status!=ChunkStatus::Sealed)
    return store_.Fence(id,state,{Code::kCorruption,"repaired replica failed structural verification"},
                        inspected.status.Summary(),UINT64_MAX,UINT64_MAX,inspected.damage?inspected.damage->reasons:InvalidFooter);
  const uint64_t pages=ChunkFormat::DataPages(state.length);
  if(!pages) return {};
  PageBuffer buffer;
  const size_t window=std::min<uint64_t>({pages,fs.BoundedBatchPages(),RepairBandwidth::kQuantum/kPageBytes});
  result=fs.AcquirePages(window,buffer);
  if(!result.ok()) return result;
  uint64_t sn=0;
  size_t discard=0;
  for(uint64_t index=0;index<pages;) {
    auto batch=buffer.pages().first(std::min<uint64_t>(window,pages-index));
    result=store_.bandwidth_.Acquire(RepairTraffic::Verify,batch.size_bytes(),deadline);
    if(result.ok()) result=fs.ReadPages(state.Object(id),index,batch,nullptr,fs.RecoveryIoDeadline(deadline));
    if(!result.ok()) return result;
    for(const auto& page:batch) {
      while(discard<topology.discarded.size() && topology.discarded[discard].first+topology.discarded[discard].count<=index) ++discard;
      const bool hole=discard<topology.discarded.size() && topology.discarded[discard].first<=index;
      if(hole) {
        if(!ChunkFormat::ZeroPage(page))
          return store_.Fence(id,state,{Code::kCorruption,"authoritative discard contains physical data"},
                              ChunkStatus::BrokenReadOnly,UINT64_MAX,UINT64_MAX,UnknownRange);
        ++index;
        continue;
      }
      const auto used=std::min<uint64_t>(kPayloadBytes,state.length-index*kPayloadBytes);
      result=ChunkFormat::ValidateReadOnlyPage(page,id,state.unique_id,index,used);
      if(!result.ok()) return store_.ClassifyFailure(id,state,std::move(result),index);
      if(ChunkFormat::WriteSeqSn(page)<sn)
        return store_.Fence(id,state,{Code::kInvalidPage,"sequence decreased after page repair"},
                            ChunkStatus::BrokenReadOnly,index*kPayloadBytes);
      sn=ChunkFormat::WriteSeqSn(page);
      ++index;
    }
  }
  return {};
}
Result ChunkRepairer::ReplaceChunk(const ChunkRepairRequest& req,const ChunkState& old,const RepairTopology& topology,
                                   Sources& sources,ChunkRepairResult& out,IoDeadline deadline) {
  auto& fs=store_.fs_;
  if(!store_.lifecycle_) return {Code::kJournalUnavailable,"whole replacement requires a lifecycle journal"};
  auto result=store_.lifecycle_->AdmitChange();
  if(!result.ok()) return result;
  ChunkState dest{topology.length,topology.final_state,topology.seal_time};
  const bool install=req.kind==RepairKind::InstallReplica;
  dest.options=install?topology.options:old.options;
  dest.target={topology.revision,topology.length,topology.seal_time};
  dest.replacement=true;
  result=ChunkHeader::NewUniqueId(dest.unique_id);
  if(!result.ok()) return result;
  if(dest.unique_id==old.unique_id) return {Code::kConflict,"replacement identity collision"};
  const auto key=dest.Object(req.chunk_id);
  result=store_.bandwidth_.Acquire(RepairTraffic::Write,kPageBytes,deadline);
  if(!result.ok()) return result;
  fs.repair_garbage.insert(key);
  result=fs.CreateDurable(key,dest.options,dest.unique_id);
  if(!result.ok()) {
    if(result.code==Code::kAlreadyExists) fs.repair_garbage.erase(key);
    return result;
  }
  result=fs.EnsureLength(key,dest.length);
  if(!result.ok()) return result;
  uint64_t sn=0;
  result=fs.NextWriteSeqSn(sn);
  if(!result.ok()) return result;
  result=Transfer(req,dest,sources,0,dest.length,sn,out,deadline,topology.discarded);
  if(!result.ok()) return result;
  ChunkState inspected=dest;
  RecoveryStats stats;
  bool retryable=false;
  result=store_.bandwidth_.Acquire(RepairTraffic::Verify,(dest.status==ChunkStatus::Sealed?2:4)*kPageBytes,deadline);
  if(result.ok()) result=fs.InspectChunk(req.chunk_id,inspected,stats,retryable);
  if(!result.ok()) return result;
  if(inspected.status!=dest.status || inspected.length!=dest.length)
    return {Code::kCorruption,"replacement header, footer or EOF failed verification"};
  // Copy and readback can span many owner yields. Recheck the authority before publishing.
  RepairTopology current_plan;
  result=ResolveTopology(req.chunk_id,current_plan,deadline);
  if(!result.ok()) return result;
  if(!topology.SameTarget(current_plan)) return {Code::kConflict,"repair authority changed during staging"};
  ChunkState current;
  result=store_.GetState(req.chunk_id,current);
  if(install) {
    if(result.code!=Code::kBusy) return {Code::kConflict,"installation reservation changed"};
  } else if(!result.ok() || current.unique_id!=old.unique_id || current.chunk_journal_sn!=old.chunk_journal_sn ||
            current.status!=old.status) return {Code::kConflict,"repair target changed before commit"};
  if(deadline.Expired()) return IoDeadline::Rejected();
  // Allocate the cleanup entry before the irreversible journal write. The KV
  // slot already exists. The old and new physical keys remain distinguishable.
  if(!install) fs.repair_garbage.insert(old.Object(req.chunk_id));
  store_.publishing_repair_=true;
  struct PublishGuard { bool& value; ~PublishGuard() { value=false; } } publication{store_.publishing_repair_};
#ifdef KYTE_ENABLE_FAULT_INJECTION
  const auto pause=[&](uint64_t us) {
    IoDeadline until(us);
    while(!until.Expired() && store_.cooperative_yield_) store_.cooperative_yield_();
  };
  KYTE_FAULT_DELAY("repair.before_replace_pause",pause);
#endif
  KYTE_FAULT_RETURN("repair.before_replace");
  result=store_.PersistState(req.chunk_id,dest,false,old.unique_id,install);
  if(!result.ok()) return store_.IsFenced()?Result{Code::kOutcomeUnknown,"replacement journal outcome requires replay"}:result;
#ifdef KYTE_ENABLE_FAULT_INJECTION
  KYTE_FAULT_DELAY("repair.after_replace_pause",pause);
#endif
  result=store_.PutState(req.chunk_id,dest);
  if(!result.ok()) return {Code::kOutcomeUnknown,"replacement committed; restart required to publish directory"};
  store_.fenced_.erase(req.chunk_id);
  store_.DropTail(req.chunk_id);
  fs.repair_garbage.erase(key);
  out.unique_id=dest.unique_id;
  out.published=true;
  return {};
}
Result ChunkRepairer::Quarantine(uint64_t id,uint64_t revision,uint64_t observed_sn,IoDeadline deadline) try {
  if(!revision || !observed_sn) return {Code::kInvalidArgument,"quarantine requires a topology revision and observed local journal SN"};
  if(store_.IsFenced()) return {Code::kJournalUnavailable,{}};
  ChunkState before;
  auto result=store_.GetState(id,before);
  if(!result.ok()) return result;
  if(before.status!=ChunkStatus::Sealed || before.chunk_journal_sn!=observed_sn)
    return {Code::kConflict,"observation does not match a healthy sealed instance"};
  RepairTopology plan;
  result=ResolveTopology(id,plan,deadline);
  if(!result.ok()) return result;
  if(deadline.Expired()) return IoDeadline::Rejected();
  if(plan.revision!=revision || plan.final_state!=ChunkStatus::Sealed || !plan.options.ValidProfile() ||
     plan.options.replica_type!=before.options.replica_type || plan.options.ec_shard_index!=before.options.ec_shard_index)
    return {Code::kConflict,"stale or mismatched quarantine authority"};
  ChunkState current;
  result=store_.GetState(id,current);
  if(!result.ok()) return result;
  if(current.unique_id!=before.unique_id || current.chunk_journal_sn!=observed_sn || current.status!=ChunkStatus::Sealed)
    return {Code::kConflict,"local instance changed during topology lookup"};
  // Isolation also revokes reads on an already-open source view through LocalChunkStore::Load.
  if(store_.repair_target_==id || store_.HasMutation(id) || store_.deleting_.contains(id) ||
     store_.recovering_id_==id || store_.trimming_.contains(id)) return {Code::kBusy,"target is in use"};
  LOG(WARNING,kytestore::logging::Fields{current.unique_id},"replica_quarantine chunk=%llu topology_revision=%llu chunk_journal_sn=%llu",
      (unsigned long long)id,(unsigned long long)revision,(unsigned long long)observed_sn);
  return store_.Fence(id,current,{},ChunkStatus::BrokenNotAvailable,UINT64_MAX,UINT64_MAX,ReplicaExcluded);
} catch(const std::bad_alloc&) { return {Code::kOutOfMemory,{}}; }
Result ChunkRepairer::Repair(const ChunkRepairRequest& req,ChunkRepairResult& output,IoDeadline deadline) {
  output={};
  if(!req.ValidTimeout()) return {Code::kInvalidArgument,"invalid repair deadline"};
  return Execute(req,output,deadline.Capped(req.timeout_us));
}
Result ChunkRepairer::RepairInBackground(const ChunkRepairRequest& req) {
  // The maintainer owns the job. Time spent waiting for bandwidth must not expire it.
  ChunkRepairResult receipt;
  return Execute(req,receipt,IoDeadline{});
}
Result ChunkRepairer::Execute(const ChunkRepairRequest& req,ChunkRepairResult& output,IoDeadline deadline) try {
  if(size_t(req.kind)>=stats_.size() || !store_.repair_options_.window_pages ||
     store_.repair_options_.window_pages>ChunkRepairOptions::kMaxWindowPages)
    return {Code::kInvalidArgument,"invalid repair kind, window or throttle"};
  auto& stats=stats_[size_t(req.kind)];
  ++stats.attempts;
  const auto started=kytestore::SystemUtil::MonotonicMicros();
  struct Timing {
    RecoveryWorkStats::ReplicaWork& stats; uint64_t started;
    ~Timing() { stats.duration_us+=kytestore::SystemUtil::MonotonicMicros()-started; }
  } timing{stats,started};
  if(store_.IsFenced()) return {Code::kJournalUnavailable,{}};
  ChunkState old;
  auto result=store_.GetState(req.chunk_id,old);
  const bool install=req.kind==RepairKind::InstallReplica;
  if(install) {
    if(result.ok()) return {Code::kAlreadyExists,"installation target is occupied"};
    if(result.code!=Code::kNotFound) return result;
  } else if(!result.ok()) return result;
  if(old.status==ChunkStatus::LogicalDeleted) return {Code::kChunkDeleted,"deleted repair target"};
  if(!install && !old.ReadyForRepair()) {
    if(!IsBroken(old.status) && store_.fenced_.contains(req.chunk_id)) return {Code::kBusy,"chunk isolation journal pending"};
    return {Code::kConflict,"repair requires a damaged replica with a seal decision"};
  }
  if(store_.repair_target_ || (store_.reclaiming_object_ && store_.reclaiming_object_->id==req.chunk_id) || store_.HasMutation(req.chunk_id) || store_.source_views_.contains(req.chunk_id) || store_.recovering_id_==req.chunk_id ||
     store_.deleting_.contains(req.chunk_id) || store_.trimming_.contains(req.chunk_id))
    return {Code::kBusy,"disk repair slot or target is busy"};
  if(req.kind!=RepairKind::Pages && store_.fs_.HasRepairGarbage(req.chunk_id))
    return {Code::kBusy,"previous repair object awaits reclamation"};
  {
    if(install) {
      result=store_.kv_->PrepareCreate(req.chunk_id);
      if(!result.ok()) return result;
    }
    struct Reservation {
      LocalKV* kv; uint64_t id;
      ~Reservation() { if(kv) kv->CancelCreate(id); }
    } reservation{install?store_.kv_:nullptr,req.chunk_id};
    store_.repair_target_=req.chunk_id;
    struct TargetGuard { std::optional<uint64_t>& id; ~TargetGuard() { id.reset(); } } guard{store_.repair_target_};
    result=Run(req,old,output,deadline);
  }
  LOG(INFO,kytestore::logging::Fields{output.published?output.unique_id:old.unique_id},"chunk_repair chunk=%llu old_uid=%llu kind=%s first_page=%llu pages=%llu verified_bytes=%llu new_uid=%llu published=%u code=%s detail=%s",
      (unsigned long long)req.chunk_id,(unsigned long long)old.unique_id,kytestore::client::kRepairNames[size_t(req.kind)].data(),
      (unsigned long long)req.first_page,(unsigned long long)req.page_count,(unsigned long long)output.verified_bytes,
      (unsigned long long)output.unique_id,unsigned(output.published),kytestore::client::CodeName(result.code),result.message.c_str());
  if(result.ok()) { ++stats.completed; stats.verified_bytes+=output.verified_bytes; }
  if(store_.notify_repair_garbage_ && !store_.fs_.repair_garbage.empty()) store_.notify_repair_garbage_();
  return result;
} catch(const std::bad_alloc&) { return {Code::kOutOfMemory,{}}; }
}
