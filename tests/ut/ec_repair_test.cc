#include "kyte/ec_repair.h"
#include "ec_repair_oracle.h"
#include <bit>
#include <cassert>

namespace kytestore::tests::ec_repair {
using kyte::v2::local::EcRepair;

// Independent bitwise polynomial oracle for the six systematic and three parity shards.
static uint8_t Product(unsigned a,unsigned b) {
  unsigned polynomial=0;
  for(unsigned i=0;i<8;++i) if((b>>i)&1) polynomial^=a<<i;
  for(int i=14;i>=8;--i) if((polynomial>>i)&1) polynomial^=0x11dU<<(i-8);
  return uint8_t(polynomial);
}
void Encode(std::array<std::string,9>& shards,size_t bytes) {
  for(size_t i=0;i<9;++i) shards[i].resize(bytes);
  for(size_t i=0;i<6;++i) for(size_t j=0;j<bytes;++j) shards[i][j]=char((j*37)^(i*17+j/13));
  for(size_t i=6;i<9;++i) for(size_t j=0;j<6;++j) {
    unsigned inverse=1;
    while(Product(inverse,i^j)!=1) ++inverse;
    for(size_t k=0;k<bytes;++k) shards[i][k]^=char(Product(inverse,uint8_t(shards[j][k])));
  }
}
int Entry(int,char**) {
  std::array<std::string,9> shards;
  Encode(shards,71);
  for(unsigned mask=0;mask<512;++mask) {
    if(std::popcount(mask)!=6) continue;
    EcRepair::Shards inputs{};
    size_t index=0;
    for(unsigned i=0;i<9;++i) if(mask&(1U<<i)) inputs[index++]=i;
    for(uint16_t missing=0;missing<9;++missing) {
      EcRepair repair;
      assert(repair.Prepare(inputs,missing));
      std::string output(71,0);
      for(size_t i=0;i<6;++i) repair.Accumulate(i,reinterpret_cast<const uint8_t*>(shards[inputs[i]].data()),
                                                    reinterpret_cast<uint8_t*>(output.data()),output.size());
      assert(output==shards[missing]);
    }
  }
  EcRepair codec;
  assert(!codec.Prepare({0,0,1,2,3,4},5));
  assert(!codec.Prepare({0,1,2,3,4,9},5));
  assert(!codec.Prepare({0,1,2,3,4,5},9));
  return 0;
}
}  // namespace kytestore::tests::ec_repair
