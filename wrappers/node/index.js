"use strict";

const net = require("node:net");

const MAGIC = Buffer.from("SD", "ascii");
const VERSION = 1;

const OP_PING = 0x01;
const OP_AUTH = 0x02;
const OP_PUT = 0x03;
const OP_GET = 0x04;
const OP_DEL = 0x05;
const OP_BATCH = 0x06;
const OP_SCAN = 0x07;
const OP_ERROR = 0x7f;

class SidDBError extends Error {
  constructor(message) {
    super(message);
    this.name = "SidDBError";
  }
}

function parseUri(uri = "siddb://127.0.0.1:9090/default") {
  const normalized = uri.includes("://") ? uri : `siddb://${uri}`;
  const u = new URL(normalized);
  if (u.protocol !== "siddb:" && u.protocol !== "siddbs:") {
    throw new SidDBError(`Unsupported scheme: ${u.protocol}`);
  }
  const host = u.hostname || "127.0.0.1";
  const port = u.port ? Number(u.port) : 9090;
  const token = decodeURIComponent(u.password || u.username || "");
  const namespace = u.pathname.replace(/^\/+/, "") || "default";
  const timeoutMs = Number(u.searchParams.get("timeout_ms") || u.searchParams.get("timeout") || 5000);
  return { host, port, token, namespace, timeoutMs };
}

function encodeValue(val) {
  return typeof val === "string" ? val : JSON.stringify(val);
}

function decodeValue(raw) {
  if (typeof raw !== "string") return raw;
  if ((raw.startsWith("{") && raw.endsWith("}")) || (raw.startsWith("[") && raw.endsWith("]"))) {
    try {
      return JSON.parse(raw);
    } catch {
      return raw;
    }
  }
  return raw;
}

class SidDB {
  constructor({ host = "127.0.0.1", port = 9090, token = "", namespace = "default", timeoutMs = 5000 } = {}) {
    this.host = host;
    this.port = port;
    this.token = token;
    this.namespace = namespace;
    this.timeoutMs = timeoutMs;
    this._sock = null;
    this._reqId = 0;
    this._buf = Buffer.alloc(0);
    this._pending = [];
  }

  static async connect(uri = "siddb://127.0.0.1:9090/default") {
    const client = new SidDB(parseUri(uri));
    await client._connect();
    return client;
  }

  _connect() {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection({ host: this.host, port: this.port });
      sock.setNoDelay(true);
      sock.setTimeout(this.timeoutMs);

      const onErr = (err) => reject(err);
      sock.once("error", onErr);
      sock.once("connect", async () => {
        sock.removeListener("error", onErr);
        this._sock = sock;
        sock.on("data", (chunk) => this._onData(chunk));
        sock.on("close", () => this._rejectAll(new SidDBError("Connection closed")));
        sock.on("error", (err) => this._rejectAll(err));
        try {
          if (this.token) {
            await this._request(OP_AUTH, { token: this.token });
          }
          resolve();
        } catch (e) {
          this.close();
          reject(e);
        }
      });
    });
  }

  _rejectAll(err) {
    while (this._pending.length > 0) {
      const { reject } = this._pending.shift();
      reject(err);
    }
    this._sock = null;
  }

  _onData(chunk) {
    this._buf = Buffer.concat([this._buf, chunk]);
    while (this._buf.length >= 12) {
      if (this._buf[0] !== MAGIC[0] || this._buf[1] !== MAGIC[1] || this._buf[2] !== VERSION) {
        this._rejectAll(new SidDBError("Invalid response frame header"));
        this.close();
        return;
      }
      const op = this._buf[3];
      const len = this._buf.readUInt32BE(8);
      if (this._buf.length < 12 + len) break;
      const body = this._buf.subarray(12, 12 + len).toString("utf8");
      this._buf = this._buf.subarray(12 + len);
      const waiter = this._pending.shift();
      if (!waiter) continue;
      try {
        const parsed = JSON.parse(body || "{}");
        if (op === OP_ERROR || parsed.ok === false) {
          waiter.reject(new SidDBError(parsed.error || "SidDB error"));
        } else {
          waiter.resolve(parsed);
        }
      } catch (e) {
        waiter.reject(e);
      }
    }
  }

  async _request(op, payload) {
    if (!this._sock) await this._connect();
    const body = Buffer.from(JSON.stringify(payload), "utf8");
    const hdr = Buffer.allocUnsafe(12);
    MAGIC.copy(hdr, 0);
    hdr[2] = VERSION;
    hdr[3] = op;
    this._reqId = (this._reqId + 1) & 0x7fffffff;
    hdr.writeUInt32BE(this._reqId, 4);
    hdr.writeUInt32BE(body.length, 8);
    return new Promise((resolve, reject) => {
      this._pending.push({ resolve, reject });
      this._sock.write(Buffer.concat([hdr, body]));
    });
  }

  use(namespace) {
    this.namespace = namespace || "default";
    return this;
  }

  async ping() {
    const res = await this._request(OP_PING, {});
    return Boolean(res.pong);
  }

  async put(key, value) {
    await this._request(OP_PUT, { ns: this.namespace, key, value: encodeValue(value) });
    return true;
  }

  async get(key) {
    const res = await this._request(OP_GET, { ns: this.namespace, key });
    return res.found ? decodeValue(res.value) : null;
  }

  async delete(key) {
    await this._request(OP_DEL, { ns: this.namespace, key });
    return true;
  }

  async batch(ops) {
    const normalized = ops.map((o) =>
      o.op === "del" || o.op === "delete"
        ? { op: "del", key: o.key }
        : { op: "put", key: o.key, value: encodeValue(o.value ?? "") }
    );
    const res = await this._request(OP_BATCH, { ns: this.namespace, ops: normalized });
    return Number(res.count || 0);
  }

  async scan(prefix = "") {
    const res = await this._request(OP_SCAN, { ns: this.namespace, prefix });
    const out = {};
    for (const [k, v] of Object.entries(res.entries || {})) {
      out[k] = decodeValue(v);
    }
    return out;
  }

  close() {
    if (this._sock) {
      this._sock.destroy();
      this._sock = null;
    }
  }
}

module.exports = { SidDB, SidDBError };
