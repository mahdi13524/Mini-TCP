"""Binary Mini-TCP packets. All multi-byte fields use network byte order."""
from dataclasses import dataclass
import json
import math
from pathlib import PureWindowsPath
import struct

MSS = 1000
MASK = (1 << 32) - 1
HEADER = struct.Struct("!IIBIHH")
SYN, ACK, FIN, DATA = 0x01, 0x02, 0x04, 0x08
META, REPORT, PROBE, SACK = 0x10, 0x20, 0x40, 0x80
MODES = ("raw", "stop_and_wait", "gbn", "sr")
HOST = "127.0.0.1"
PORT = 9000


def wire(isn, relative):
    return (isn + relative) & MASK


def relative(number, isn):
    return (number - isn) & MASK


def checksum(data):
    """16-bit Internet checksum, with a virtual trailing zero for odd lengths."""
    padded = data + b"\0" if len(data) % 2 else data
    total = sum(struct.unpack(f"!{len(padded) // 2}H", padded))
    while total >> 16:
        total = (total & 0xffff) + (total >> 16)
    return (~total) & 0xffff


class ChecksumError(ValueError):
    pass


@dataclass(frozen=True)
class Packet:
    seq: int
    ack: int
    flags: int
    window: int = 0
    payload: bytes = b""

    def encode(self):
        header = (self.seq, self.ack, self.flags, self.window, len(self.payload))
        body = HEADER.pack(*header, 0) + self.payload
        return HEADER.pack(*header, checksum(body)) + self.payload

    @classmethod
    def decode(cls, data):
        if len(data) < HEADER.size:
            raise ValueError("short header")
        seq, ack, flags, window, size, received = HEADER.unpack_from(data)
        # Offset 15 is odd in this packed header. Recompute with the field zero,
        # rather than assuming that the transmitted checksum is word-aligned.
        zeroed = data[:HEADER.size - 2] + b"\0\0" + data[HEADER.size:]
        if checksum(zeroed) != received:
            raise ChecksumError("invalid Internet checksum")
        if size != len(data) - HEADER.size:
            raise ValueError("invalid payload length")
        return cls(seq, ack, flags, window, data[HEADER.size:])


def encode_json(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode("ascii")


def decode_json(data):
    obj = json.loads(data)
    if not isinstance(obj, dict):
        raise ValueError("expected a JSON object")
    return obj


def chunk_count(size):
    return (size + MSS - 1) // MSS


def chunk_size(number, size):
    return min(MSS, max(0, size - (number - 1) * MSS))


def checked_number(value, *, probability=False):
    result = float(value)
    if not math.isfinite(result) or result < 0 or (probability and result > 1):
        raise ValueError("expected a finite probability in [0,1] or a non-negative delay")
    return result


def checked_filename(name):
    # Accept only a basename, using Windows rules on every operating system.
    if (not isinstance(name, str) or not name or name in {".", ".."}
            or PureWindowsPath(name).name != name
            or any(ord(c) < 32 or c in '<>:"/\\|?*' for c in name)
            or name.endswith((" ", ".")) or len(name.encode("utf-8")) > 240):
        raise ValueError("invalid basename")
    return name
