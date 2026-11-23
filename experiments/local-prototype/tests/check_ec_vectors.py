#!/usr/bin/env python3
"""Independent GF log-table oracle, not proof of ISA-L wire compatibility.

C++ encoder uses bitwise multiplication and exponentiation inverses. This oracle
constructs log/antilog tables using generator x and independently computes every
parity byte, including padding, for three geometries. No third-party code copied.
"""
import subprocess
import sys


def field_tables():
    exponent = []
    logarithm = [0] * 256
    element = 1
    for power in range(255):
        exponent.append(element)
        logarithm[element] = power
        element <<= 1
        if element & 256:
            element ^= 0x11D
    if element != 1 or len(set(exponent)) != 255:
        raise AssertionError("invalid field tables")
    return exponent, logarithm


def expected_vectors():
    exponent, logarithm = field_tables()
    data = bytes((i * 73 + i // 4096) % 251 for i in range(3 * 4096))
    result = []
    for k, m in ((2, 1), (4, 2), (8, 3)):
        shard_size = ((len(data) + k * 4096 - 1) // (k * 4096)) * 4096
        padded = data + bytes(k * shard_size - len(data))
        for row in range(k, k + m):
            parity = bytearray(shard_size)
            for column in range(k):
                coefficient_log = (255 - logarithm[row ^ column]) % 255
                source = padded[column * shard_size:(column + 1) * shard_size]
                for index, value in enumerate(source):
                    if value:
                        parity[index] ^= exponent[(coefficient_log + logarithm[value]) % 255]
            result.append(parity.hex())
    return result


def main():
    actual = subprocess.check_output([sys.argv[1], "--parity-vectors"], text=True).splitlines()
    expected = expected_vectors()
    if actual != expected:
        raise AssertionError("C++ parity differs from independent log-table oracle")
    print("all parity bytes match independent Python GF log-table oracle")


if __name__ == "__main__":
    main()
