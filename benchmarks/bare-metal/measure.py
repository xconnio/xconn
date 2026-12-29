"""Prints the flash and static RAM of each built variant as JSON.

Flash counts the allocated sections stored in the image; static RAM counts the writable ones.
Heap arenas and the ESP32's stack have their own sections and are left out of both.
"""

import json
import struct
import sys
from pathlib import Path

SHT_NOBITS = 8
SHF_WRITE = 1
SHF_ALLOC = 2
# The bare-metal heap, and the ESP32's stack and heap in reclaimed memory.
EXCLUDED = {".heap", ".stack", ".dram2_uninit"}


def sections(path):
    data = Path(path).read_bytes()
    if data[:4] != b"\x7fELF" or data[4] != 1 or data[5] != 1:
        raise SystemExit(f"{path}: expected a little-endian 32-bit ELF file")
    shoff, = struct.unpack_from("<I", data, 0x20)
    shentsize, shnum, shstrndx = struct.unpack_from("<HHH", data, 0x2E)
    headers = [struct.unpack_from("<IIIIIIIIII", data, shoff + i * shentsize) for i in range(shnum)]
    names = headers[shstrndx][4]
    for name, kind, flags, _, _, size, *_ in headers:
        yield data[names + name:data.index(b"\0", names + name)].decode(), kind, flags, size


def measure(path):
    flash = ram = 0
    for name, kind, flags, size in sections(path):
        if name in EXCLUDED or not flags & SHF_ALLOC:
            continue
        if kind != SHT_NOBITS:
            flash += size
        if flags & SHF_WRITE:
            ram += size
    return {"flash": flash, "ram": ram}


root, *variants = sys.argv[1:]
report = {
    target.name: {variant: measure(target / f"{variant}.elf") for variant in variants}
    for target in sorted(Path(root).iterdir())
    if target.is_dir() and (target / f"{variants[0]}.elf").exists()
}
print(json.dumps(report, indent=2))
