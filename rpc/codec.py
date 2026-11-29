"""Marshalling for the RPC layer (Week 11): two codecs behind one interface.

    json   text, human readable, C-accelerated in CPython; bytes must be base64 encoded (+33 % size)
    bin    compact tagged binary (varint integers, raw bytes); pure Python, so slower on small
           messages but much cheaper for bulk byte payloads such as DFS blocks

Both are lossless for: None, bool, int, float, str, bytes, list, tuple (decoded as list), dict with
str keys. The frame header carries the codec id, so a server answers every client in its own codec.
"""
import base64
import json
import struct

JSON, BIN = 1, 2
NAMES = {"json": JSON, "bin": BIN}

_T_NONE, _T_FALSE, _T_TRUE, _T_INT, _T_FLOAT, _T_STR, _T_BYTES, _T_LIST, _T_DICT = range(9)
_F64 = struct.Struct(">d")


# ----------------------------------------------------------------------------- json
def _json_default(obj):
    if isinstance(obj, (bytes, bytearray)):
        return {"$b": base64.b64encode(bytes(obj)).decode("ascii")}
    raise TypeError(f"not serialisable: {type(obj).__name__}")


def _json_hook(d):
    if len(d) == 1 and "$b" in d:
        return base64.b64decode(d["$b"])
    return d


def json_encode(obj):
    return json.dumps(obj, separators=(",", ":"), default=_json_default).encode("utf-8")


def json_decode(data):
    return json.loads(data.decode("utf-8"), object_hook=_json_hook)


# ----------------------------------------------------------------------------- bin
def _put_varint(out, n):
    while n > 0x7F:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)


def _get_varint(buf, i):
    shift = n = 0
    while True:
        b = buf[i]
        i += 1
        n |= (b & 0x7F) << shift
        if not b & 0x80:
            return n, i
        shift += 7


def _enc(out, obj):
    if obj is None:
        out.append(_T_NONE)
    elif obj is True:
        out.append(_T_TRUE)
    elif obj is False:
        out.append(_T_FALSE)
    elif isinstance(obj, int):
        out.append(_T_INT)
        _put_varint(out, (obj << 1) ^ (obj >> 63) if -(1 << 62) <= obj < (1 << 62) else _big(obj))
    elif isinstance(obj, float):
        out.append(_T_FLOAT)
        out += _F64.pack(obj)
    elif isinstance(obj, str):
        raw = obj.encode("utf-8")
        out.append(_T_STR)
        _put_varint(out, len(raw))
        out += raw
    elif isinstance(obj, (bytes, bytearray, memoryview)):
        out.append(_T_BYTES)
        _put_varint(out, len(obj))
        out += obj
    elif isinstance(obj, (list, tuple)):
        out.append(_T_LIST)
        _put_varint(out, len(obj))
        for item in obj:
            _enc(out, item)
    elif isinstance(obj, dict):
        out.append(_T_DICT)
        _put_varint(out, len(obj))
        for k, v in obj.items():
            if not isinstance(k, str):
                raise TypeError("bin codec: dict keys must be str")
            _enc(out, k)
            _enc(out, v)
    else:
        raise TypeError(f"not serialisable: {type(obj).__name__}")


def _big(obj):
    raise OverflowError("bin codec: integers must fit in 63 bits")


def _dec(buf, i):
    tag = buf[i]
    i += 1
    if tag == _T_NONE:
        return None, i
    if tag == _T_TRUE:
        return True, i
    if tag == _T_FALSE:
        return False, i
    if tag == _T_INT:
        z, i = _get_varint(buf, i)
        return (z >> 1) ^ -(z & 1), i
    if tag == _T_FLOAT:
        return _F64.unpack_from(buf, i)[0], i + 8
    if tag == _T_STR:
        n, i = _get_varint(buf, i)
        return bytes(buf[i:i + n]).decode("utf-8"), i + n
    if tag == _T_BYTES:
        n, i = _get_varint(buf, i)
        return bytes(buf[i:i + n]), i + n
    if tag == _T_LIST:
        n, i = _get_varint(buf, i)
        items = []
        for _ in range(n):
            item, i = _dec(buf, i)
            items.append(item)
        return items, i
    if tag == _T_DICT:
        n, i = _get_varint(buf, i)
        d = {}
        for _ in range(n):
            k, i = _dec(buf, i)
            d[k], i = _dec(buf, i)
        return d, i
    raise ValueError(f"bin codec: bad tag {tag}")


def bin_encode(obj):
    out = bytearray()
    _enc(out, obj)
    return bytes(out)


def bin_decode(data):
    value, end = _dec(memoryview(data), 0)
    if end != len(data):
        raise ValueError("bin codec: trailing bytes")
    return value


ENCODERS = {JSON: json_encode, BIN: bin_encode}
DECODERS = {JSON: json_decode, BIN: bin_decode}


AUTO = 0


def has_bytes(obj, depth=4):
    """True when a message carries a bytes value (shallow walk). Used by the adaptive codec policy."""
    if isinstance(obj, (bytes, bytearray)):
        return True
    if depth <= 0:
        return False
    if isinstance(obj, dict):
        return any(has_bytes(v, depth - 1) for v in obj.values())
    if isinstance(obj, (list, tuple)):
        return any(has_bytes(v, depth - 1) for v in obj[:8])
    return False


def pick(obj):
    """Adaptive policy backed by experiment A4: json (C-accelerated) for structured messages, bin when bulk bytes are present."""
    return BIN if has_bytes(obj) else JSON


def codec_id(name):
    return AUTO if name == "auto" else NAMES[name]
