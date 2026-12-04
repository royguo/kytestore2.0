#include <lz4.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static double micros(void) {
  struct timespec time;
  clock_gettime(CLOCK_MONOTONIC_RAW, &time);
  return time.tv_sec * 1e6 + time.tv_nsec / 1e3;
}

// Keep allocation, input generation and verification outside both timed loops.
static int measure(const char seed[4096], int length) {
  const int bound = LZ4_compressBound(length);
  char* input = malloc(length);
  char* encoded = malloc(bound);
  char* restored = malloc(length);
  if (!input || !encoded || !restored) exit(1);
  for (int round = 0; round < 5; ++round) {
    for (int sample = 0; sample < 2; ++sample) {
      const int repeat = (round + sample) % 2;
      uint32_t state = 0x12345678;
      for (int i = 0; i < length; ++i) {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        input[i] = repeat ? seed[i % 4096] : (char)(state >> 24);
      }
      int bytes = LZ4_compress_default(input, encoded, length, bound);
      if (!bytes || LZ4_decompress_safe(encoded, restored, bytes, length) != length || memcmp(input, restored, length))
        return 1;
      const int iterations = 240;
      const double start = micros();
      for (int i = 0; i < iterations; ++i) {
        bytes = LZ4_compress_default(input, encoded, length, bound);
        if (!bytes) return 1;
      }
      const double encoded_at = micros();
      for (int i = 0; i < iterations; ++i)
        if (LZ4_decompress_safe(encoded, restored, bytes, length) != length) return 1;
      const double end = micros();
      if (memcmp(input, restored, length)) return 1;
      printf("%d,%d,%s,%d,%d,%d,%.3f,%.3f\n", LZ4_versionNumber(), round, repeat ? "repeated-readme" : "prng", length,
             bytes, iterations, (encoded_at - start) / iterations, (end - encoded_at) / iterations);
    }
  }
  free(restored);
  free(encoded);
  free(input);
  return 0;
}

int main(int argc, char** argv) {
  if (argc != 2) {
    fprintf(stderr, "Usage: blob_rpc_lz4_probe SEED_FILE\n");
    return 2;
  }
  char seed[4096];
  FILE* file = fopen(argv[1], "rb");
  if (!file || fread(seed, 1, sizeof(seed), file) != sizeof(seed)) return 1;
  fclose(file);
  puts("lz4_version,round,input,logical_bytes,encoded_bytes,iterations,encode_us,decode_us");
  return measure(seed, 65536) || measure(seed, 1048576);
}
