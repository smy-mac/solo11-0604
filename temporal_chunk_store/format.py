"""Bounded, checksummed disk formats."""
import json
import re
import struct
import zlib

LOW = -(1 << 63)
HIGH = (1 << 63) - 1
WAL_LIMIT = 8 << 20
BLOCK_LIMIT = 2048
PAYLOAD = 65536
META = 1 << 20
HEADER = struct.Struct('>4sII')


class Corruption(ValueError):
    pass


def require(condition):
    if not condition:
        raise Corruption('invalid disk structure or checksum')


def integer(value, low=LOW, high=HIGH):
    return type(value) is int and low <= value <= high


def channel(value):
    return isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_-]{1,48}', value) is not None


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def frame(magic, body):
    return HEADER.pack(magic, len(body), zlib.crc32(body)) + body


def read_frame(stream, magic, maximum, remaining=None):
    header = stream.read(HEADER.size)
    require(len(header) == HEADER.size)
    signature, size, checksum = HEADER.unpack(header)
    require(signature == magic and size <= maximum)
    require(remaining is None or HEADER.size + size <= remaining)
    body = stream.read(size)
    require(len(body) == size and zlib.crc32(body) == checksum)
    return body


def document(magic, obj):
    return frame(magic, canonical(obj))


def read_document(path, magic):
    with path.open('rb') as stream:
        value = json.loads(read_frame(stream, magic, META))
        require(not stream.read(1))
        return value


def varint(value):
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return result


def zigzag(value):
    return (value << 1) ^ (value >> 63)


def signed(value):
    return (value >> 1) ^ -(value & 1)


def encode_block(name, window, rows, channel_id):
    payload = bytearray()
    previous = 0
    for index, (time, seq, value) in enumerate(rows):
        payload += varint(time - previous if index else zigzag(time))
        payload += varint(seq)
        payload.append(value is not None)
        if value is not None:
            payload += varint(zigzag(value))
        previous = time
    require(len(payload) <= PAYLOAD and 0 < len(rows) <= 1024)
    require(integer(channel_id, 1, HIGH))
    # The eighth field is the stable channel incarnation ID. Seven-field
    # metas remain valid on disk for directories written before renames.
    meta = [name, window, len(rows), rows[0][0], rows[-1][0],
            min(row[1] for row in rows), max(row[1] for row in rows), channel_id]
    header = canonical(meta)
    return meta, frame(b'TCB1', struct.pack('>H', len(header)) + header + payload)


def decode_block(path, expected):
    with path.open('rb') as stream:
        body = read_frame(stream, b'TCB1', PAYLOAD + 514)
        require(not stream.read(1))
    require(len(body) >= 2)
    size = int.from_bytes(body[:2], 'big')
    require(0 < size <= 512 and size + 2 <= len(body))
    meta = json.loads(body[2:2 + size])
    require(canonical(meta) == canonical(expected))
    require(len(meta) in (7, 8))
    if len(meta) == 8:
        require(integer(meta[7], 1, HIGH))
    name, window, count, first, last, seq_min, seq_max = meta[:7]
    require(channel(name) and integer(window, LOW // 1024, HIGH // 1024))
    require(integer(count, 1, 1024) and integer(first) and integer(last))
    require(integer(seq_min, 1, HIGH) and integer(seq_max, seq_min, HIGH))
    payload = body[2 + size:]
    require(len(payload) <= PAYLOAD)
    offset = 0

    def read_int():
        nonlocal offset
        value = 0
        for shift in range(0, 70, 7):
            require(offset < len(payload))
            byte = payload[offset]
            offset += 1
            value |= (byte & 127) << shift
            if byte < 128:
                require(value < 1 << 64 and (shift == 0 or byte != 0))
                return value
        raise Corruption('overlong varint')

    rows = []
    for _ in range(count):
        delta = read_int()
        time = rows[-1][0] + delta if rows else signed(delta)
        seq = read_int()
        require(integer(time) and time // 1024 == window and seq_min <= seq <= seq_max)
        require(not rows or (time, seq) > rows[-1][:2])
        require(offset < len(payload) and payload[offset] in (0, 1))
        present = payload[offset]
        offset += 1
        rows.append((time, seq, signed(read_int()) if present else None))
    require(offset == len(payload) and rows[0][0] == first and rows[-1][0] == last)
    require(min(row[1] for row in rows) == seq_min and max(row[1] for row in rows) == seq_max)
    return rows
