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
  bool SourceFailed() const { return failed_source_!=nullptr; }
  bool SelectAlternates(RepairTopology& fresh,bool opened,std::vector<ReplicaLocation>& failed_donors,
                        std::vector<ReplicaLocation>& rotated_members) const {
    // Read errors identify a donor. A local transfer or readback error only
    // identifies a set. Rotate one member and keep its healthy EC partners eligible.
    const ReplicaLocation* alternate=nullptr;
    if(failed_source_) {
      // An open can fail against an obsolete address hint. A newly resolved
      // endpoint for that same disk can establish a fresh, identity-checked view.
      const bool changed_endpoint=!opened && std::any_of(fresh.sources.begin(),fresh.sources.end(),[&](const auto& location) {
        return location.SameReplica(*failed_source_) &&
               (location.host!=failed_source_->host || location.port!=failed_source_->port);
      });
      if(!changed_endpoint) failed_donors.push_back(*failed_source_);
    }
    else if(opened) {
      alternate=NextMember(rotated_members);
      if(!alternate) return false;
      rotated_members.push_back(*alternate);
      if(count_==1) failed_donors.push_back(*alternate);
    }
    std::erase_if(fresh.sources,[&](const auto& location) {
      return Contains(failed_donors,location) || (alternate && location.SameReplica(*alternate));
    });
    return CanSupply(fresh);
  }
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
        if(result.ok()) { count_=1; failed_source_=nullptr; return {}; }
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
      if(!ec) { count_=1; failed_source_=nullptr; return {}; }
      used[location.shard]=true;
      shards[count_++]=location.shard;
      if(count_==EcRepair::kData) {
        if(!codec_.Prepare(shards,topology.options.ec_shard_index))
          return {Code::kInvalidArgument,"singular EC repair matrix"};
        failed_source_=nullptr;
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
  static bool Contains(std::span<const ReplicaLocation> locations,const ReplicaLocation& candidate) {
    return std::any_of(locations.begin(),locations.end(),[&](const auto& entry){ return entry.SameReplica(candidate); });
  }
  const ReplicaLocation* NextMember(std::span<const ReplicaLocation> tried) const {
    for(size_t i=0;i<count_;++i)
      if(!Contains(tried,*locations_[i])) return locations_[i];
    return nullptr;
  }
  static bool CanSupply(const RepairTopology& plan) {
    if(plan.options.replica_type!=kytestore::ReplicaType::Ec6_3) return !plan.sources.empty();
    std::array<bool,EcRepair::kTotal> distinct{};
    for(const auto& location:plan.sources) {
      if(location.shard==plan.options.ec_shard_index) return true;
      if(location.shard<distinct.size()) distinct[location.shard]=true;
    }
    return std::count(distinct.begin(),distinct.end(),true)>=EcRepair::kData;
  }
  static Result SourceError(Result result,const ReplicaLocation& source,uint64_t opened_uid=0) {
    result.message+="; source="+source.host+" port="+std::to_string(source.port)+" chunk="+std::to_string(source.chunk_id);
    if(opened_uid) result.message+=" uid="+std::to_string(opened_uid);
    if(source.shard!=KYTESTORE_NO_EC_SHARD) result.message+=" shard="+std::to_string(source.shard);
    return result;
  }
  Result OpenOne(ReplicaClient& client,const RepairTopology& topology,const ReplicaLocation& location,size_t slot,IoDeadline deadline) {
    if(deadline.Expired()) return IoDeadline::Rejected();
    auto failed=[&](Result error,uint64_t uid=0) {
      failed_source_=&location;
      return SourceError(std::move(error),location,uid);
    };
    std::unique_ptr<ReplicaReader> reader;
    auto result=client.Open(location,reader,deadline);
    if(!result.ok()) return failed(std::move(result));
    if(!reader) return failed({Code::kInternal,"missing source view"});
    const auto& d=reader->descriptor;
    if((d.seal_revision!=topology.revision) || !d.unique_id || d.length!=topology.length || d.disposition!=topology.final_state || d.readable_end!=d.length ||
       d.seal_time!=topology.seal_time || d.options.replica_type!=topology.options.replica_type ||
       d.options.ec_shard_index!=location.shard || d.options.capacity!=topology.options.capacity)
      return failed({Code::kConflict,"source differs from authoritative descriptor"},d.unique_id);
    readers_[slot]=std::move(reader);
    locations_[slot]=&location;
    return {};
  }
  Result ReadOne(size_t slot,uint64_t offset,std::span<const iovec> buffers,IoDeadline deadline) {
    size_t bytes=0;
    for(const auto& b:buffers) bytes+=b.iov_len;
    auto result=budget_.Acquire(RepairTraffic::Receive,bytes,deadline);
    if(!result.ok()) return result;
    result=readers_[slot]->Read(offset,buffers,deadline);
    if(!result.ok()) {
      failed_source_=locations_[slot];
      return SourceError(std::move(result),*failed_source_,readers_[slot]->descriptor.unique_id);
    }
    return result;
  }
  const ReplicaLocation* failed_source_=nullptr;
  std::array<const ReplicaLocation*,EcRepair::kData> locations_{};
  std::array<std::unique_ptr<ReplicaReader>,EcRepair::kData> readers_;
  RepairBandwidth& budget_;
  size_t count_=0;
  EcRepair codec_;
  std::vector<uint8_t> scratch_;
  std::array<iovec,RepairBandwidth::kQuantum/kPageBytes> iov_;
};

Result ChunkRepairer::PageSequence(uint64_t id,const ChunkState& state,uint64_t first,uint64_t end,uint64_t& sequence,
                                   std::optional<uint64_t>& invalid_page,std::span<const DiscardedPages> discarded,IoDeadline deadline) {
  invalid_page.reset();
  auto& fs=store_.fs_;
  const auto total=ChunkFormat::DataPages(state.length);
  const auto damage=state.damage?std::span(state.damage->pages).first(state.damage->count)
                                :std::span<const DamageInfo::Range>{};
  const auto damaged_at=[&](uint64_t index) {
    return std::find_if(damage.begin(),damage.end(),[&](const auto& r) {
      return index>=r.first && index-r.first<r.count;
    });
  };
  // A replica may still serve a CRC-valid page inside an MS discard. Preserve
  // its sequence when rewriting its neighbor. Scan physical holes in bounded batches.
  auto neighbor=[&](uint64_t cursor,bool left,uint64_t& sn) -> Result {
    while(left?cursor!=0:cursor<total) {
      const uint64_t index=left?cursor-1:cursor;
      if(auto bad=damaged_at(index);bad!=damage.end()) {
        cursor=left?bad->first:bad->first+bad->count;
        continue;
      }
      const auto range=std::lower_bound(discarded.begin(),discarded.end(),index,
          [](const DiscardedPages& r,uint64_t page){return r.first+r.count<=page;});
      const bool abandoned=range!=discarded.end() && range->first<=index;
      uint64_t count=1;
      if(abandoned) {
        const auto available=left?cursor-range->first:std::min(total,range->first+range->count)-cursor;
        count=std::min<uint64_t>({available,fs.BoundedBatchPages(),RepairBandwidth::kQuantum/kPageBytes});
      }
      const uint64_t start=left?cursor-count:cursor;
      PageBuffer buffer;
      auto result=store_.bandwidth_.Acquire(RepairTraffic::Verify,count*kPageBytes,deadline);
      if(result.ok()) result=fs.AcquirePages(count,buffer);
      if(result.ok()) result=fs.ReadPages(state.Object(id),start,buffer.pages().first(count),nullptr,fs.RecoveryIoDeadline(deadline));
      if(!result.ok()) return result;
      for(size_t i=0;i<count;++i) {
        const auto slot=left?count-1-i:i;
        const auto page_index=start+slot;
        const auto& page=buffer.data[slot];
        if(abandoned && (ChunkFormat::ZeroPage(page) || damaged_at(page_index)!=damage.end())) continue;
        const size_t used=std::min<uint64_t>(kPayloadBytes,state.length-page_index*kPayloadBytes);
        result=ChunkFormat::ValidateLogicalPage(page,id,state,page_index,used);
        if(result.ok()) { sn=ChunkFormat::WriteSeqSn(page); return {}; }
        if(!abandoned) {
          invalid_page=page_index;
          return result;
        }
      }
      cursor=left?start:start+count;
    }
    return {};
  };
  uint64_t left=0,right=0;
  auto result=neighbor(first,true,left);
  if(result.ok()) result=neighbor(end,false,right);
  if(!result.ok()) return result;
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
    const bool missing_live_object=result.code==Code::kNotFound && (prefix || request.kind==RepairKind::Pages);
    if(missing_live_object || (request.kind==RepairKind::Pages && fs.DeviceFailure(result.code)))
      return store_.ClassifyFailure(request.chunk_id,prefix?*prefix:dest,std::move(result));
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
        if(!result.ok()) return local_failure(std::move(result));
        const auto page=begin/kPayloadBytes;
        result=ChunkFormat::ValidateReadOnlyPage(*original.data,request.chunk_id,prefix->unique_id,page,used);
        if(!result.ok())
          return store_.Fence(request.chunk_id,*prefix,std::move(result),ChunkStatus::BrokenReadOnly,begin,page,PageChecksum);
        if(std::memcmp(original.data->data()+kHeaderBytes,buffer.Payload(0).data(),used)!=0)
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
            result=CheckRepairTarget(request.chunk_id,dest);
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
bool ChunkRepairer::RetryableFailure(Code code) {
  switch(code) {
    case Code::kBusy: case Code::kUnavailable: case Code::kIoError: case Code::kIoTimeout:
    case Code::kDeadlineExceeded: case Code::kNoSpace: case Code::kOutOfMemory:
    case Code::kCrcFailed: case Code::kCorruption: case Code::kInvalidPage: return true;
    default: return false;
  }
}
Result ChunkRepairer::ResolveTopology(uint64_t id,RepairTopology& plan,IoDeadline deadline) {
  Result result;
  const size_t max_attempts=store_.repair_options_.attempts_per_source_set;
  for(size_t attempt=0;attempt<max_attempts;++attempt) {
    if(deadline.Expired()) return IoDeadline::Rejected();
    if(store_.bandwidth_.Stopping()) return {Code::kUnavailable,"repair is stopping"};
    RepairTopology next;
    result=topology_.Resolve(id,next,deadline.Capped(kytestore::client::ClientOptions::kDefaultTimeoutUs));
    if(result.ok()) { plan=std::move(next); return {}; }
    if(!RetryableFailure(result.code)) break;
    if(store_.cooperative_yield_) store_.cooperative_yield_();
  }
  return result;
}
Result ChunkRepairer::Run(const ChunkRepairRequest& req,const ChunkState& old,ChunkRepairResult& out,IoDeadline deadline,
                          RepairTopology* resolved) {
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
  RepairTopology fetched;
  auto& topology=resolved?*resolved:fetched;
  if(!resolved) {
    auto result=ResolveTopology(req.chunk_id,topology,deadline);
    if(!result.ok()) return result;
  }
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
  return RepairWithSources(req,old,remaining,topology,out,deadline);
}

Result ChunkRepairer::RepairWithSources(const ChunkRepairRequest& req,const ChunkState& old,const DamageInfo& remaining,
                                        RepairTopology& topology,ChunkRepairResult& out,IoDeadline deadline) {
  Result result;
  auto& stats=stats_[size_t(req.kind)];
  const bool whole=req.kind!=RepairKind::Pages;
  // Keep one private generation across attempts. Only a verified publication can select it.
  uint64_t staging_uid=0;
  std::vector<ReplicaLocation> failed_donors,rotated_members;
  for(size_t round=0;round<ChunkRepairOptions::kMaxSourceSetsPerJob;++round) {
    const size_t max_attempts=store_.repair_options_.attempts_per_source_set;
    for(size_t attempt=1;attempt<=max_attempts;++attempt) {
      if(deadline.Expired()) return IoDeadline::Rejected();
      if(store_.bandwidth_.Stopping()) return {Code::kUnavailable,"repair is stopping"};
      if(round || attempt>1) ++stats.retries;
      out={};
      Sources sources(store_.bandwidth_);
      result=sources.Open(peers_,topology,req.chunk_id,deadline);
      const bool opened=result.ok();
      if(opened) {
        if(deadline.Expired()) return IoDeadline::Rejected();
        if(req.kind!=RepairKind::InstallReplica) {
          auto current=CheckRepairTarget(req.chunk_id,old);
          if(!current.ok()) return current;
        }
        if(req.kind==RepairKind::MissingTail) result=CompleteTail(req,old,topology,sources,staging_uid,out,deadline);
        else if(whole) result=ReplaceChunk(req,old,topology,sources,staging_uid,out,deadline);
        else result=RepairPages(req,old,remaining,topology,sources,out,deadline);
      }
      if(result.ok() || store_.IsFenced() || out.published ||
         (!sources.SourceFailed() && !RetryableFailure(result.code))) return result;
      sources.Close();
      // A partially created object belongs to GC. A committed or newly fenced target
      // must be re-observed by the next job before another repair can act on it.
      if(!staging_uid && whole && store_.fs_.HasRepairGarbage(req.chunk_id)) return result;
      if(req.kind!=RepairKind::InstallReplica && !CheckRepairTarget(req.chunk_id,old).ok()) return result;
      if(store_.cooperative_yield_) store_.cooperative_yield_();
      if(attempt!=max_attempts) continue;

      if(round+1==ChunkRepairOptions::kMaxSourceSetsPerJob) return result;
      RepairTopology fresh;
      auto resolved=ResolveTopology(req.chunk_id,fresh,deadline);
      if(!resolved.ok()) return resolved;
      if(!topology.SameTarget(fresh)) return {Code::kConflict,"repair authority changed during source reselection"};

      if(!sources.SelectAlternates(fresh,opened,failed_donors,rotated_members)) return result;
      ++stats.source_reselections;
      LOG(WARNING,kytestore::logging::Fields{old.unique_id},
          "repair_source_reselect chunk=%llu revision=%llu round=%zu candidates=%zu code=%s detail=%s",
          (unsigned long long)req.chunk_id,(unsigned long long)topology.revision,round+1,fresh.sources.size(),
          kytestore::client::CodeName(result.code),result.message.c_str());
      topology.sources=std::move(fresh.sources);
    }
  }
  return result;
}

Result ChunkRepairer::CompleteTail(const ChunkRepairRequest& req,const ChunkState& old,const RepairTopology& topology,
                                   Sources& sources,uint64_t& staging_uid,ChunkRepairResult& out,IoDeadline deadline) {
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
    return ReplaceChunk(req,old,topology,sources,staging_uid,out,deadline);
  auto result=fs.EnsureLength(old.Object(req.chunk_id),dest.length);
  uint64_t sn=0;
  std::optional<uint64_t> invalid_page;
  if(result.ok()) result=PageSequence(req.chunk_id,old,first,ChunkFormat::DataPages(old.length),sn,invalid_page,topology.discarded,deadline);
  if(!result.ok()) {
    if(invalid_page || result.code==Code::kNotFound)
      return store_.ClassifyFailure(req.chunk_id,old,std::move(result),invalid_page.value_or(UINT64_MAX));
    return result;
  }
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
  result=VerifyInPlaceStructure(req.chunk_id,dest,deadline);
  if(!result.ok()) return result;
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
Result ChunkRepairer::VerifyInPlaceStructure(uint64_t id,const ChunkState& expected,IoDeadline deadline) {
  const bool sealed=expected.status==ChunkStatus::Sealed;
  auto result=store_.bandwidth_.Acquire(RepairTraffic::Verify,(sealed?2:1)*kPageBytes,deadline);
  if(!result.ok()) return result;
  ChunkState inspected=expected;
  RecoveryStats stats;
  bool retryable=false;
  result=store_.fs_.InspectChunk(id,inspected,stats,retryable);
  if(!result.ok()) return result;
  if(inspected.status==expected.status && inspected.length==expected.length) return {};
  // These checks inspect the live object. Its confirmed damage belongs to the next repair decision.
  if(inspected.status==ChunkStatus::BrokenNotAvailable)
    return store_.Fence(id,expected,{sealed?Code::kCorruption:Code::kChunkBroken,"invalid local repair target identity or extent"});
  return store_.Fence(id,expected,{Code::kCorruption,"repaired target footer or logical length failed verification"},
                      ChunkStatus::BrokenReadOnly,UINT64_MAX,UINT64_MAX,inspected.damage?inspected.damage->reasons:UnknownRange);
}
Result ChunkRepairer::CheckRepairTarget(uint64_t id,const ChunkState& selected) const {
  if(store_.IsFenced()) return {Code::kJournalUnavailable,"journal failed during repair"};
  ChunkState current;
  auto result=store_.GetState(id,current);
  if(!result.ok()) return result;
  if(store_.marking_.contains(id) || current.unique_id!=selected.unique_id || current.status!=selected.status ||
     current.length!=selected.length || current.chunk_journal_sn!=selected.chunk_journal_sn || current.damage!=selected.damage ||
     current.target!=selected.target || current.recheck_pending!=selected.recheck_pending || current.read_limit!=selected.read_limit)
    return {Code::kConflict,"target or recorded damage changed during repair"};
  return {};
}
Result ChunkRepairer::RepairPages(const ChunkRepairRequest& req,const ChunkState& old,const DamageInfo& remaining,const RepairTopology& topology,Sources& sources,
                                  ChunkRepairResult& out,IoDeadline deadline) {
  auto result=VerifyInPlaceStructure(req.chunk_id,old,deadline);
  if(!result.ok()) return result;
  uint64_t sn=0;
  std::optional<uint64_t> invalid_page;
  result=PageSequence(req.chunk_id,old,req.first_page,req.first_page+req.page_count,sn,invalid_page,topology.discarded,deadline);
  if(!result.ok()) return store_.ClassifyFailure(req.chunk_id,old,std::move(result),invalid_page.value_or(UINT64_MAX));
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
  result=CheckRepairTarget(req.chunk_id,old);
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
  result=CheckRepairTarget(req.chunk_id,old);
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
  auto result=VerifyInPlaceStructure(id,state,deadline);
  if(!result.ok()) return result;
  const uint64_t pages=ChunkFormat::DataPages(state.length);
  if(!pages) return {};
  PageBuffer buffer;
  const size_t window=std::min<uint64_t>({pages,fs.BoundedBatchPages(),RepairBandwidth::kQuantum/kPageBytes});
  result=fs.AcquirePages(window,buffer);
  if(!result.ok()) return result;
  uint64_t sn=0;
  auto discarded=std::span(topology.discarded);
  for(uint64_t index=0;index<pages;) {
    // An in-place repair leaves abandoned pages alone, including valid data
    // on a replica which missed Trim. Only fresh replacements promise zero pages.
    if(!discarded.empty() && index==discarded.front().first) {
      index+=discarded.front().count;
      discarded=discarded.subspan(1);
      continue;
    }
    const auto end=discarded.empty()?pages:discarded.front().first;
    auto batch=buffer.pages().first(std::min<uint64_t>(window,end-index));
    result=store_.bandwidth_.Acquire(RepairTraffic::Verify,batch.size_bytes(),deadline);
    if(result.ok()) result=fs.ReadPages(state.Object(id),index,batch,nullptr,fs.RecoveryIoDeadline(deadline));
    if(!result.ok()) return result;
    for(const auto& page:batch) {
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
                                   Sources& sources,uint64_t& staging_uid,ChunkRepairResult& out,IoDeadline deadline) {
  auto& fs=store_.fs_;
  if(!store_.lifecycle_) return {Code::kJournalUnavailable,"whole replacement requires a lifecycle journal"};
  auto result=store_.lifecycle_->AdmitChange();
  if(!result.ok()) return result;
  ChunkState dest{topology.length,topology.final_state,topology.seal_time};
  const bool install=req.kind==RepairKind::InstallReplica;
  dest.options=install?topology.options:old.options;
  dest.target={topology.revision,topology.length,topology.seal_time};
  dest.replacement=true;
  dest.unique_id=staging_uid;
  if(!staging_uid) {
    result=ChunkHeader::NewUniqueId(dest.unique_id);
    if(!result.ok()) return result;
    if(dest.unique_id==old.unique_id) return {Code::kConflict,"replacement identity collision"};
    result=store_.bandwidth_.Acquire(RepairTraffic::Write,kPageBytes,deadline);
    if(!result.ok()) return result;
    const auto key=dest.Object(req.chunk_id);
    fs.repair_garbage.insert(key);
    result=fs.CreateDurable(key,dest.options,dest.unique_id);
    if(!result.ok()) {
      if(result.code==Code::kAlreadyExists) fs.repair_garbage.erase(key);
      return result;
    }
    staging_uid=dest.unique_id;
  }
  const auto key=dest.Object(req.chunk_id);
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
Result ChunkRepairer::RepairInBackground(const KVRecord& candidate) try {
  const auto& state=candidate.state;
  if(!state.ReadyForRepair()) return {Code::kConflict,"repair requires a damaged replica with a seal decision"};
  RepairTopology topology;
  auto result=ResolveTopology(candidate.id,topology,{});
  if(!result.ok()) return result;
  // The lookup can yield before we own the repair slot. Keep the decision
  // bound to the instance and damage the maintainer actually observed.
  result=CheckRepairTarget(candidate.id,state);
  if(!result.ok()) return result;
  ChunkRepairRequest request{candidate.id,RepairKind::WholeChunk};
  if(topology.discarded.empty() && state.damage && state.status==ChunkStatus::BrokenReadOnly) {
    if(state.damage->reasons==MissingSuffix) request.kind=RepairKind::MissingTail;
    else if(state.WasSealed() && state.damage->reasons==PageChecksum && state.damage->count) {
      const auto range=state.damage->pages[0];
      request={candidate.id,RepairKind::Pages,range.first,range.count};
    }
  }
  // The initial authority read also supplies the transfer plan. A long
  // bandwidth wait has no job deadline; publication rechecks that plan.
  ChunkRepairResult receipt;
  return Execute(request,receipt,{},&topology);
} catch(const std::bad_alloc&) { return {Code::kOutOfMemory,{}}; }
Result ChunkRepairer::Execute(const ChunkRepairRequest& req,ChunkRepairResult& output,IoDeadline deadline,RepairTopology* resolved) try {
  if(size_t(req.kind)>=stats_.size() || !store_.repair_options_.ValidSourceAttempts() || !store_.repair_options_.window_pages ||
     store_.repair_options_.window_pages>ChunkRepairOptions::kMaxWindowPages)
    return {Code::kInvalidArgument,"invalid repair kind, window or source attempt count"};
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
    result=Run(req,old,output,deadline,resolved);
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
