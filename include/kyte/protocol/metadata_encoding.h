#pragma once
#include "kyte/chunk_types.h"
#include "kyte/crc32c.h"
#include "kytestore/system_util.h"
#include <string_view>

namespace kyte::v2::local {
class MetadataEncoding {
 public:
  static void Put(char* p,uint64_t value,size_t bytes=8) {
    for(size_t i=0;i<bytes;++i) p[i]=char(value>>(8*i));
  }
  static uint64_t Get(const char* p,size_t bytes=8) {
    uint64_t value=0;
    for(size_t i=0;i<bytes;++i) value|=uint64_t(static_cast<unsigned char>(p[i]))<<(8*i);
    return value;
  }
  static constexpr size_t kControlBytes=188;
  static void PutControl(char* p,const ReplicaControl& c) {
    Put(p,c.target.revision); Put(p+8,c.target.size); Put(p+16,c.target.time);
    Put(p+24,c.old_tail_write_seq_sn); Put(p+32,c.old_tail_crc,4);
    Put(p+36,unsigned(c.pending_write) | (unsigned(c.verify_old_tail)<<1),4);
    Put(p+176,c.pending_end); Put(p+184,c.pending_crc,4);
    if(!c.damage) return;
    Put(p+40,c.damage->reasons,4); Put(p+44,c.damage->count,4);
    for(size_t i=0;i<c.damage->count;++i) {
      Put(p+48+16*i,c.damage->pages[i].first); Put(p+56+16*i,c.damage->pages[i].count);
    }
  }
  static bool GetControl(const char* p,ReplicaControl& c) {
    c={};
    c.target={Get(p),Get(p+8),Get(p+16)};
    if(!c.target.revision && (c.target.size || c.target.time)) return false;
    const auto flags=Get(p+36,4);
    if(flags>3 || (flags==2)) return false;
    c.pending_write=flags&1; c.verify_old_tail=flags&2;
    c.pending_end=Get(p+176); c.pending_crc=Get(p+184,4);
    if((!c.pending_write && c.pending_end) || (!c.pending_end && c.pending_crc)) return false;
    c.old_tail_write_seq_sn=Get(p+24); c.old_tail_crc=Get(p+32,4);
    if(!c.verify_old_tail && (c.old_tail_write_seq_sn || c.old_tail_crc)) return false;
    DamageInfo damage;
    damage.reasons=Get(p+40,4); damage.count=Get(p+44,4);
    if((damage.reasons&~DamageInfo::kReasons) || damage.count>DamageInfo::kMaxRanges ||
       (damage.count && !(damage.reasons&PageChecksum))) return false;
    uint64_t end=0;
    for(size_t i=0;i<DamageInfo::kMaxRanges;++i) {
      const uint64_t first=Get(p+48+i*16), count=Get(p+56+i*16);
      if(i>=damage.count) { if(first || count) return false; continue; }
      if(!count || first>uint64_t(INT64_MAX)/kPayloadBytes || count>UINT64_MAX-first || (i && first<=end)) return false;
      damage.pages[i]={first,count};
      end=first+count;
    }
    if(damage.reasons) c.damage=std::make_shared<const DamageInfo>(damage);
    return true;
  }
  static bool ValidStorageId(std::string_view id) {
    return kytestore::SystemUtil::ValidStorageId(id);
  }
  static uint32_t UpdateCrc(uint32_t crc,const char* data,size_t size) { return ~ExtendCrc32c(~crc,{data,size}); }
  static uint32_t Policy(const ChunkCreateProfile& options,bool recheck_pending) {
    return options.Flags() | (recheck_pending ? 2U : 0U);
  }
  static bool ReadPolicy(uint32_t value,ChunkDisposition status,ChunkCreateProfile& options,bool& recheck_pending) {
    const auto target=(value>>1)&3;
    if(target>1 || (target && status!=ChunkStatus::BrokenReadOnly)) return false;
    if (!options.SetFlags(value & ~6U)) return false;
    recheck_pending=target!=0;
    return true;
  }
};
}
