import json
import socket
import struct
import sys

# Windows keeps every closed connection in TIME_WAIT for 4 minutes and has only ~16k dynamic ports, so a client that opens one
# connection per message (this protocol) runs out of ports in seconds under load. An abortive close (RST) skips TIME_WAIT.
_ABORTIVE = sys.platform == "win32"


def send_json(host, port, message, timeout=5.0):
    data = (json.dumps(message) + "\n").encode("utf-8")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
        client.settimeout(timeout)
        if _ABORTIVE:
            client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        client.connect((host, port))
        client.sendall(data)
        buffer = b""
        while b"\n" not in buffer:
            chunk = client.recv(4096)
            if not chunk:
                break
            buffer += chunk
    if not buffer:
        raise ConnectionError("No response received")
    return json.loads(buffer.split(b"\n", 1)[0].decode("utf-8"))
