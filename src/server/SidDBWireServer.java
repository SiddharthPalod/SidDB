package server;

import engine.SidDBEngine;
import tx.WriteBatch;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Language-agnostic framed TCP wire protocol server for SidDB (:9090).
 *
 * Frame layout (12-byte big-endian header + UTF-8 JSON body):
 *   [Magic: 2B "SD"][Version: 1B = 1][OpCode: 1B][ReqID: 4B][PayloadLen: 4B][JSON Body]
 */
public class SidDBWireServer implements AutoCloseable {

    public static final byte MAGIC_0 = 'S';
    public static final byte MAGIC_1 = 'D';
    public static final byte VERSION = 1;
    public static final int MAX_FRAME_LEN = 16 * 1024 * 1024; // 16 MB cap

    public static final byte OP_PING  = 0x01;
    public static final byte OP_AUTH  = 0x02;
    public static final byte OP_PUT   = 0x03;
    public static final byte OP_GET   = 0x04;
    public static final byte OP_DEL   = 0x05;
    public static final byte OP_BATCH = 0x06;
    public static final byte OP_SCAN  = 0x07;
    public static final byte OP_ERROR = 0x7F;

    private final String bindHost;
    private final int port;
    private final SidDBEngine engine;
    private final byte[] authTokenBytes;
    private final ExecutorService pool = Executors.newCachedThreadPool();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private ServerSocket serverSocket;

    public SidDBWireServer(String bindHost, int port, SidDBEngine engine, String authToken) {
        this.bindHost = (bindHost == null || bindHost.isEmpty()) ? "0.0.0.0" : bindHost;
        this.port = port;
        this.engine = engine;
        this.authTokenBytes = (authToken != null && !authToken.isEmpty())
                ? authToken.getBytes(StandardCharsets.UTF_8)
                : null;
    }

    public void start() throws IOException {
        if (!running.compareAndSet(false, true)) return;
        serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new InetSocketAddress(bindHost, port));
        pool.submit(this::acceptLoop);
        System.out.println(" [*] SidDB Wire Protocol listening on tcp://" + bindHost + ":" + port);
    }

    private void acceptLoop() {
        while (running.get() && serverSocket != null && !serverSocket.isClosed()) {
            try {
                Socket client = serverSocket.accept();
                client.setTcpNoDelay(true);
                pool.submit(() -> handleClient(client));
            } catch (IOException e) {
                if (!running.get()) break;
            }
        }
    }

    private void handleClient(Socket socket) {
        boolean authenticated = (authTokenBytes == null);
        try (socket;
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {

            while (running.get()) {
                byte m0;
                try {
                    m0 = in.readByte();
                } catch (EOFException eof) {
                    break;
                }
                byte m1 = in.readByte();
                byte ver = in.readByte();
                byte op = in.readByte();
                int reqId = in.readInt();
                int len = in.readInt();

                if (m0 != MAGIC_0 || m1 != MAGIC_1 || ver != VERSION) {
                    sendFrame(out, OP_ERROR, reqId, "{\"ok\":false,\"error\":\"invalid frame header\"}");
                    break;
                }
                if (len < 0 || len > MAX_FRAME_LEN) {
                    sendFrame(out, OP_ERROR, reqId, "{\"ok\":false,\"error\":\"frame too large\"}");
                    break;
                }

                byte[] bodyBytes = new byte[len];
                in.readFully(bodyBytes);
                String body = new String(bodyBytes, StandardCharsets.UTF_8);

                if (op == OP_PING) {
                    sendFrame(out, OP_PING, reqId, "{\"ok\":true,\"pong\":true}");
                    continue;
                }

                if (op == OP_AUTH) {
                    String provided = extractString(body, "token");
                    if (authTokenBytes == null || (provided != null &&
                            MessageDigest.isEqual(authTokenBytes, provided.getBytes(StandardCharsets.UTF_8)))) {
                        authenticated = true;
                        sendFrame(out, OP_AUTH, reqId, "{\"ok\":true}");
                    } else {
                        sendFrame(out, OP_ERROR, reqId, "{\"ok\":false,\"error\":\"unauthorized\"}");
                    }
                    continue;
                }

                if (!authenticated) {
                    sendFrame(out, OP_ERROR, reqId, "{\"ok\":false,\"error\":\"authentication required\"}");
                    continue;
                }

                handleAuthorizedOp(out, op, reqId, body);
            }
        } catch (IOException ignored) {
        }
    }

    private void handleAuthorizedOp(DataOutputStream out, byte op, int reqId, String body) throws IOException {
        String ns = normalizeNs(extractString(body, "ns"));
        switch (op) {
            case OP_PUT: {
                String key = extractString(body, "key");
                String val = extractString(body, "value");
                if (key == null) {
                    sendFrame(out, OP_ERROR, reqId, "{\"ok\":false,\"error\":\"missing key\"}");
                    return;
                }
                engine.put(namespacedKey(ns, key), val == null ? "" : val);
                sendFrame(out, OP_PUT, reqId, "{\"ok\":true}");
                break;
            }
            case OP_GET: {
                String key = extractString(body, "key");
                if (key == null) {
                    sendFrame(out, OP_ERROR, reqId, "{\"ok\":false,\"error\":\"missing key\"}");
                    return;
                }
                Object val = engine.get(namespacedKey(ns, key));
                if (val == null) {
                    sendFrame(out, OP_GET, reqId, "{\"ok\":true,\"found\":false,\"value\":null}");
                } else {
                    sendFrame(out, OP_GET, reqId, "{\"ok\":true,\"found\":true,\"value\":" + jsonString(val.toString()) + "}");
                }
                break;
            }
            case OP_DEL: {
                String key = extractString(body, "key");
                if (key == null) {
                    sendFrame(out, OP_ERROR, reqId, "{\"ok\":false,\"error\":\"missing key\"}");
                    return;
                }
                engine.delete(namespacedKey(ns, key));
                sendFrame(out, OP_DEL, reqId, "{\"ok\":true}");
                break;
            }
            case OP_BATCH: {
                List<Map<String, String>> ops = parseOpsArray(body);
                WriteBatch batch = new WriteBatch();
                for (Map<String, String> item : ops) {
                    String kind = item.getOrDefault("op", "put").toLowerCase();
                    String k = item.get("key");
                    if (k == null) continue;
                    if ("del".equals(kind) || "delete".equals(kind)) {
                        batch.delete(namespacedKey(ns, k));
                    } else {
                        batch.put(namespacedKey(ns, k), item.getOrDefault("value", ""));
                    }
                }
                engine.write(batch);
                sendFrame(out, OP_BATCH, reqId, "{\"ok\":true,\"count\":" + batch.size() + "}");
                break;
            }
            case OP_SCAN: {
                String prefix = extractString(body, "prefix");
                if (prefix == null) prefix = "";
                String nsPrefix = ns + "\0";
                String fullPrefix = nsPrefix + prefix;
                StringBuilder sb = new StringBuilder("{\"ok\":true,\"entries\":{");
                boolean first = true;
                for (String k : engine.keys()) {
                    if (k.startsWith(fullPrefix)) {
                        Object v = engine.get(k);
                        if (v != null) {
                            if (!first) sb.append(",");
                            first = false;
                            String userKey = k.substring(nsPrefix.length());
                            sb.append(jsonString(userKey)).append(":").append(jsonString(v.toString()));
                        }
                    }
                }
                sb.append("}}");
                sendFrame(out, OP_SCAN, reqId, sb.toString());
                break;
            }
            default:
                sendFrame(out, OP_ERROR, reqId, "{\"ok\":false,\"error\":\"unknown opcode\"}");
        }
    }

    private static void sendFrame(DataOutputStream out, byte op, int reqId, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        out.writeByte(MAGIC_0);
        out.writeByte(MAGIC_1);
        out.writeByte(VERSION);
        out.writeByte(op);
        out.writeInt(reqId);
        out.writeInt(bytes.length);
        out.write(bytes);
        out.flush();
    }

    public static String normalizeNs(String ns) {
        return (ns == null || ns.trim().isEmpty()) ? "default" : ns.trim();
    }

    public static String namespacedKey(String ns, String key) {
        return normalizeNs(ns) + "\0" + key;
    }

    private static String extractString(String json, String field) {
        if (json == null) return null;
        Pattern p = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*(?:\"((?:\\\\.|[^\"\\\\])*)\"|([^,}\\]]+))");
        Matcher m = p.matcher(json);
        if (!m.find()) return null;
        if (m.group(1) != null) {
            return unescapeJson(m.group(1));
        }
        String raw = m.group(2).trim();
        return "null".equals(raw) ? null : raw;
    }

    private static List<Map<String, String>> parseOpsArray(String json) {
        List<Map<String, String>> list = new ArrayList<>();
        if (json == null) return list;
        Pattern objPat = Pattern.compile("\\{([^{}]+)\\}");
        int arrStart = json.indexOf("\"ops\"");
        if (arrStart < 0) return list;
        Matcher m = objPat.matcher(json.substring(arrStart));
        while (m.find()) {
            String obj = "{" + m.group(1) + "}";
            Map<String, String> map = new HashMap<>();
            String op = extractString(obj, "op");
            String key = extractString(obj, "key");
            String val = extractString(obj, "value");
            if (op != null) map.put("op", op);
            if (key != null) map.put("key", key);
            if (val != null) map.put("value", val);
            list.add(map);
        }
        return list;
    }

    private static String unescapeJson(String s) {
        return s.replace("\\\"", "\"")
                .replace("\\\\", "\\")
                .replace("\\n", "\n")
                .replace("\\r", "\r")
                .replace("\\t", "\t");
    }

    private static String jsonString(String s) {
        if (s == null) return "null";
        return "\"" + s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t") + "\"";
    }

    @Override
    public void close() {
        running.set(false);
        try {
            if (serverSocket != null) serverSocket.close();
        } catch (IOException ignored) {}
        pool.shutdownNow();
    }
}
