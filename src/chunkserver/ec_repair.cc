#include "kyte/ec_repair.h"
#include <algorithm>

namespace kyte::v2::local {
uint8_t EcRepair::Multiply(uint8_t a,uint8_t b) {
  uint8_t result=0;
  while(b) {
    if(b&1) result^=a;
    a=uint8_t((a<<1)^((a&0x80)?0x1d:0));
    b>>=1;
  }
  return result;
}
uint8_t EcRepair::Inverse(uint8_t n) {
  uint8_t result=1;
  for(unsigned power=254;power;power>>=1) {
    if(power&1) result=Multiply(result,n);
    n=Multiply(n,n);
  }
  return result;
}
uint8_t EcRepair::Coefficient(size_t row,size_t column) {
  return row<kData ? uint8_t(row==column) : Inverse(uint8_t(row^column));
}
bool EcRepair::Prepare(const Shards& sources,uint16_t target) {
  if(target>=kTotal) return false;
  std::array<std::array<uint8_t,2*kData>,kData> matrix{};
  for(size_t i=0;i<kData;++i) {
    if(sources[i]>=kTotal) return false;
    for(size_t j=0;j<kData;++j) matrix[i][j]=Coefficient(sources[i],j);
    matrix[i][kData+i]=1;
  }
  for(size_t column=0;column<kData;++column) {
    auto pivot=column;
    while(pivot<kData && !matrix[pivot][column]) ++pivot;
    if(pivot==kData) return false;
    std::swap(matrix[column],matrix[pivot]);
    const auto inverse=Inverse(matrix[column][column]);
    for(auto& value:matrix[column]) value=Multiply(value,inverse);
    for(size_t i=0;i<kData;++i) {
      if(i==column) continue;
      const auto factor=matrix[i][column];
      for(size_t j=0;j<2*kData;++j) matrix[i][j]^=Multiply(factor,matrix[column][j]);
    }
  }
  for(size_t i=0;i<kData;++i) {
    uint8_t factor=0;
    for(size_t j=0;j<kData;++j) factor^=Multiply(Coefficient(target,j),matrix[j][kData+i]);
    for(size_t n=0;n<256;++n) table_[i][n]=Multiply(factor,uint8_t(n));
  }
  return true;
}
void EcRepair::Accumulate(size_t source,const uint8_t* input,uint8_t* output,size_t bytes) const {
  const auto& products=table_[source];
  for(size_t i=0;i<bytes;++i) output[i]^=products[input[i]];
}
}
