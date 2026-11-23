# Reference EC codec v1

Identifier: `cauchy-gf256-11d`, version `1`. This is a new local reference format,
not an interoperability claim for generic "Reed-Solomon", ISA-L, Jerasure, Ceph or
another project's encoder. Same k/m does not establish codec compatibility.

## Exact encoding

- GF(256): polynomial x^8 + x^4 + x^3 + x^2 + 1 (`0x11d`).
- Input is nonempty and its length L is a multiple of 4096.
- k >= 2, m >= 1, k + m <= 255 (not every permitted geometry is tested).
- Fragment length S = ceil(L / (k * 4096)) * 4096.
- Append zero bytes to input until length k*S; split into k contiguous fragments.
- Generator rows [0,k) form the identity matrix. For parity row r in [k,k+m),
  coefficient at column c is GF_inverse(r XOR c).
- Encode each byte independently using that generator matrix. Parity indices are
  k through k+m-1. Fragment order/indices must persist exactly.
- Decoder validates every supplied index, duplicate and length, then uses the first
  k supplied fragments and Gauss-Jordan inversion; returns only the original L bytes.

This systematic Cauchy construction is designed to be MDS: any k correct shards
suffice. Tests enumerate all k-subsets for (2,1), (4,2), (8,3) with a deterministic
three-page input, including padding. They do not establish every geometry or input.
The independent Python log/antilog-table oracle compares **every parity byte** for
these cases against the C++ bitwise-field implementation. It is separately authored
verification, not third-party codec certification or an external library check.

## Integrity and production limits

This decoder handles **erasures, not undetected errors**. A wrong shard with a valid
length/index may silently corrupt reconstructed output. Callers must verify each
shard using an expected checksum from trusted committed metadata and reject corrupt
shards before decoding; that distributed metadata/checksum pipeline is not wired.
The local file prototype's FNV-1a header detects some accidental corruption but is
not a cryptographic authenticator and is not a production shard-integrity design.

The implementation is scalar, whole-fragment-in-memory, and has no concurrency,
SIMD, streaming, RDMA, repair scheduler or distributed commit integration. It must
not be selected by any production path until checksum, metadata format/version,
performance and fault-recovery gates pass. No performance claims are made.
