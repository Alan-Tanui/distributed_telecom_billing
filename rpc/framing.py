"""Length-prefixed frames:  [codec id: 1 byte][payload length: 4 bytes, big endian][payload]."""
import socket
import struct

HEADER = struct.Struct(">BI")
MAX_FRAME = 256 * 1024 * 1024


class FrameError(ConnectionError):
    pass


def send_frame(sock, codec, payload):
    sock.sendall(HEADER.pack(codec, len(payload)) + payload)
    return HEADER.size + len(payload)


def _recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(min(1 << 20, n - len(buf)))
        if not chunk:
            raise FrameError("connection closed")
        buf += chunk
    return bytes(buf)


def recv_frame(sock):
    """Returns (codec id, payload, bytes read). Raises FrameError on a closed connection."""
    head = _recv_exact(sock, HEADER.size)
    codec, length = HEADER.unpack(head)
    if length > MAX_FRAME:
        raise FrameError(f"frame too large: {length}")
    return codec, _recv_exact(sock, length), HEADER.size + length


def tune(sock):
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock
