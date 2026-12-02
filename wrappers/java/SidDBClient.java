import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Single-file zero-dependency Java drop-in wrapper for SidDB (:9090).
 */
public class SidDBClient implements AutoCloseable {

    private static final byte MAGIC_0 = 'S';
    private static final byte MAGIC_1 = 'D';
    private static final byte VERSION = 1;

    private static final byte OP_PING  = 0x01;
    private static final byte OP_AUTH  = 0x02;
    private static final byte OP_PUT   = 0x03;
    private static final byte OP_GET   = 0x04;
    private static final byte OP_DEL   = 0x05;
    private static final byte OP_SCAN  = 0x07;
    private static final byte OP_ERROR = 0x7F;

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private String namespace;
    private int reqId = 0;

    private SidDBClient(String host, int port, String token, String namespace, int timeoutMs) throws IOException {
        this.namespace = (namespace == null || namespace.isEmpty()) ? "default" : namespace;
        this.socket = new Socket();
        this.socket.connect(new InetSocketAddress(host, port), timeoutMs);
        this.socket.setSoTimeout(timeoutMs);
        this.socket.setTcpNoDelay(true);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));

        if (token != null && !token.isEmpty()) {
            String resp = rpc(OP_AUTH, "{\"token\":" + jsonStr(token) + "}");
            if (!resp.contains("\"ok\":true")) {
                close();
                throw new IOException("SidDB authentication failed: " + resp);
            }
        }
    }

    public static SidDBClient connect(String uriStr) throws IOException {
        if (!uriStr.contains("://")) uriStr = "siddb://" + uriStr;
        URI uri = URI.create(uriStr);
        String host = (uri.getHost() != null) ? uri.getHost() : "127.0.0.1";
        int port = (uri.getPort() > 0) ? uri.getPort() : 9090;
        String token = "";
        if (uri.getRawUserInfo() != null && !uri.getRawUserInfo().isEmpty()) {
            String ui = uri.getRawUserInfo();
            int colon = ui.indexOf(':');
            token = URLDecoder.decode(colon >= 0 ? ui.substring(colon + 1) : ui, StandardCharsets.UTF_8);
        }
        String ns = (uri.getPath() != null) ? uri.getPath().replaceAll("^/+", "") : "default";
        if (ns.isEmpty()) ns = "default";
        return new SidDBClient(host, port, token, ns, 5000);
    }

    public SidDBClient use(String namespace) {
        this.namespace = (namespace == null || namespace.isEmpty()) ? "default" : namespace;
        return this;
    }

    public boolean ping() throws IOException {
        return rpc(OP_PING, "{}").contains("\"pong\":true");
    }

    public void put(String key, String value) throws IOException {
        String body = "{\"ns\":" + jsonStr(namespace) + ",\"key\":" + jsonStr(key) + ",\"value\":" + jsonStr(value == null ? "" : value) + "}";
        rpc(OP_PUT, body);
    }

    public String get(String key) throws IOException {
        String body = "{\"ns\":" + jsonStr(namespace) + ",\"key\":" + jsonStr(key) + "}";
        String resp = rpc(OP_GET, body);
        if (!resp.contains("\"found\":true")) return null;
        return extractString(resp, "value");
    }

    public void delete(String key) throws IOException {
        String body = "{\"ns\":" + jsonStr(namespace) + ",\"key\":" + jsonStr(key) + "}";
        rpc(OP_DEL, body);
    }

    public Map<String, String> scan(String prefix) throws IOException {
        String body = "{\"ns\":" + jsonStr(namespace) + ",\"prefix\":" + jsonStr(prefix == null ? "" : prefix) + "}";
        String resp = rpc(OP_SCAN, body);
        Map<String, String> out = new LinkedHashMap<>();
        int idx = resp.indexOf("\"entries\":{");
        if (idx < 0) return out;
        String sub = resp.substring(idx + "\"entries\":{".length());
        int end = sub.lastIndexOf('}');
        if (end > 0) sub = sub.substring(0, end);
        Matcher m = Pattern.compile("\"((?:\\\\.|[^\"\\\\])*)\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"").matcher(sub);
        while (m.find()) {
            out.put(unescape(m.group(1)), unescape(m.group(2)));
        }
        return out;
    }

    private synchronized String rpc(byte op, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        out.writeByte(MAGIC_0);
        out.writeByte(MAGIC_1);
        out.writeByte(VERSION);
        out.writeByte(op);
        out.writeInt(++reqId);
        out.writeInt(bytes.length);
        out.write(bytes);
        out.flush();

        byte m0 = in.readByte(), m1 = in.readByte(), ver = in.readByte(), rop = in.readByte();
        in.readInt();
        int rlen = in.readInt();
        if (m0 != MAGIC_0 || m1 != MAGIC_1 || ver != VERSION) {
            throw new IOException("Invalid SidDB frame header");
        }
        byte[] rbuf = new byte[rlen];
        in.readFully(rbuf);
        String resp = new String(rbuf, StandardCharsets.UTF_8);
        if (rop == OP_ERROR || resp.contains("\"ok\":false")) {
            throw new IOException("SidDB error: " + resp);
        }
        return resp;
    }

    private static String jsonStr(String s) {
        if (s == null) return "null";
        return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t") + "\"";
    }

    private static String unescape(String s) {
        return s.replace("\\\"", "\"").replace("\\\\", "\\")
                .replace("\\n", "\n").replace("\\r", "\r").replace("\\t", "\t");
    }

    private static String extractString(String json, String field) {
        Matcher m = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"").matcher(json);
        return m.find() ? unescape(m.group(1)) : null;
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
