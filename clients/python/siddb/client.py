import json
import socket
import struct
import time
from urllib.parse import parse_qs, unquote, urlparse

MAGIC = b"SD"
VERSION = 1

OP_PING = 0x01
OP_AUTH = 0x02
OP_PUT = 0x03
OP_GET = 0x04
OP_DEL = 0x05
OP_BATCH = 0x06
OP_SCAN = 0x07
OP_ERROR = 0x7F


class SidDBError(Exception):
    pass


class SidDBBatch:
    def __init__(self, client: "SidDB"):
        self._client = client
        self._ops = []

    def put(self, key: str, value) -> "SidDBBatch":
        self._ops.append({"op": "put", "key": key, "value": _encode_value(value)})
        return self

    def delete(self, key: str) -> "SidDBBatch":
        self._ops.append({"op": "del", "key": key})
        return self

    def commit(self) -> int:
        if not self._ops:
            return 0
        res = self._client._request(OP_BATCH, {"ns": self._client.namespace, "ops": self._ops})
        self._ops.clear()
        return int(res.get("count", 0))

    def __enter__(self) -> "SidDBBatch":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is None and self._ops:
            self.commit()


def _encode_value(val) -> str:
    if isinstance(val, str):
        return val
    return json.dumps(val, separators=(",", ":"))


def _decode_value(raw):
    if raw is None or not isinstance(raw, str):
        return raw
    if (raw.startswith("{") and raw.endswith("}")) or (raw.startswith("[") and raw.endswith("]")):
        try:
            return json.loads(raw)
        except Exception:
            return raw
    return raw


def parse_siddb_uri(uri: str):
    if "://" not in uri:
        uri = "siddb://" + uri
    parsed = urlparse(uri)
    if parsed.scheme not in ("siddb", "siddbs"):
        raise ValueError(f"Unsupported scheme: {parsed.scheme}")
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 9090
    token = unquote(parsed.password or parsed.username or "")
    ns = parsed.path.lstrip("/") or "default"
    qs = parse_qs(parsed.query)
    timeout_ms = int(qs.get("timeout_ms", qs.get("timeout", ["5000"]))[0])
    return host, port, token, ns, timeout_ms / 1000.0


class SidDB:
    def __init__(self, host="127.0.0.1", port=9090, token="", namespace="default", timeout=5.0, max_retries=3):
        self.host = host
        self.port = port
        self.token = token
        self.namespace = namespace
        self.timeout = timeout
        self.max_retries = max_retries
        self._sock = None
        self._req_id = 0
        self._connect()

    @classmethod
    def connect(cls, uri: str = "siddb://127.0.0.1:9090/default") -> "SidDB":
        host, port, token, ns, timeout = parse_siddb_uri(uri)
        return cls(host=host, port=port, token=token, namespace=ns, timeout=timeout)

    def _connect(self):
        self.close()
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._sock = sock
        if self.token:
            res = self._send_once(OP_AUTH, {"token": self.token})
            if not res.get("ok"):
                self.close()
                raise SidDBError(res.get("error", "authentication failed"))

    def _recv_exact(self, n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            chunk = self._sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("SidDB connection closed")
            buf.extend(chunk)
        return bytes(buf)

    def _send_once(self, op: int, payload: dict) -> dict:
        if self._sock is None:
            raise ConnectionError("Not connected")
        self._req_id = (self._req_id + 1) & 0x7FFFFFFF
        req_id = self._req_id
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        header = struct.pack(">2sBBII", MAGIC, VERSION, op, req_id, len(body))
        self._sock.sendall(header + body)

        rhdr = self._recv_exact(12)
        magic, ver, rop, rreq, rlen = struct.unpack(">2sBBII", rhdr)
        if magic != MAGIC or ver != VERSION:
            raise SidDBError("Invalid response frame header")
        rbody = self._recv_exact(rlen) if rlen > 0 else b"{}"
        data = json.loads(rbody.decode("utf-8"))
        if rop == OP_ERROR or not data.get("ok", True):
            raise SidDBError(data.get("error", "SidDB error"))
        return data

    def _request(self, op: int, payload: dict) -> dict:
        delay = 0.05
        last_err = None
        for attempt in range(self.max_retries):
            try:
                if self._sock is None:
                    self._connect()
                return self._send_once(op, payload)
            except (OSError, ConnectionError) as e:
                last_err = e
                self.close()
                if attempt + 1 < self.max_retries:
                    time.sleep(delay)
                    delay = min(delay * 2, 1.0)
        raise SidDBError(f"Connection failed after {self.max_retries} attempts: {last_err}")

    def use(self, namespace: str) -> "SidDB":
        self.namespace = namespace or "default"
        return self

    def ping(self) -> bool:
        return bool(self._request(OP_PING, {}).get("pong"))

    def put(self, key: str, value) -> bool:
        self._request(OP_PUT, {"ns": self.namespace, "key": key, "value": _encode_value(value)})
        return True

    def get(self, key: str, default=None):
        res = self._request(OP_GET, {"ns": self.namespace, "key": key})
        if not res.get("found"):
            return default
        return _decode_value(res.get("value"))

    def delete(self, key: str) -> bool:
        self._request(OP_DEL, {"ns": self.namespace, "key": key})
        return True

    def scan(self, prefix: str = "") -> dict:
        res = self._request(OP_SCAN, {"ns": self.namespace, "prefix": prefix})
        entries = res.get("entries", {})
        return {k: _decode_value(v) for k, v in entries.items()}

    def batch(self) -> SidDBBatch:
        return SidDBBatch(self)

    def close(self):
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def __enter__(self) -> "SidDB":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
