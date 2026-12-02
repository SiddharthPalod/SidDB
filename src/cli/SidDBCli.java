package cli;

import server.SidDBServer;

import java.io.File;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URL;

/**
 * Unified CLI entrypoint for SidDB:
 *   siddb start [--bind 0.0.0.0] [--port 9090] [--http-port 8080] [--data-dir ~/.siddb/data] [--token <secret>] [--cluster-mode single|multi]
 *   siddb healthcheck [--addr 127.0.0.1:9090]
 *   siddb version
 */
public class SidDBCli {

    public static final String VERSION = "0.1.0";

    public static void main(String[] args) throws Exception {
        if (args.length == 0 || "--help".equals(args[0]) || "-h".equals(args[0]) || "help".equals(args[0])) {
            printHelp();
            return;
        }

        String sub = args[0].toLowerCase();
        switch (sub) {
            case "version":
            case "--version":
            case "-v":
                System.out.println("siddb " + VERSION + " (Java " + System.getProperty("java.version") + ")");
                break;

            case "healthcheck":
                System.exit(runHealthcheck(args));
                break;

            case "start":
                runStart(args);
                break;

            default:
                System.err.println("Unknown subcommand: " + args[0]);
                printHelp();
                System.exit(1);
        }
    }

    private static void runStart(String[] args) throws Exception {
        String bind = envOrDefault("SIDDB_BIND", "0.0.0.0");
        int wirePort = parseIntOrDefault(envOrDefault("SIDDB_PORT", "9090"), 9090);
        int httpPort = parseIntOrDefault(envOrDefault("SIDDB_HTTP_PORT", "8080"), 8080);
        String defaultDataDir = new File(System.getProperty("user.home"), ".siddb/data").getAbsolutePath();
        String dataDir = envOrDefault("SIDDB_DATA_DIR", defaultDataDir);
        String token = envOrDefault("SIDDB_TOKEN", "");
        String clusterMode = envOrDefault("SIDDB_CLUSTER_MODE", "single");

        for (int i = 1; i < args.length; i++) {
            switch (args[i]) {
                case "--bind":
                    if (i + 1 < args.length) bind = args[++i];
                    break;
                case "--port":
                    if (i + 1 < args.length) wirePort = parseIntOrDefault(args[++i], wirePort);
                    break;
                case "--http-port":
                    if (i + 1 < args.length) httpPort = parseIntOrDefault(args[++i], httpPort);
                    break;
                case "--data-dir":
                    if (i + 1 < args.length) dataDir = args[++i];
                    break;
                case "--token":
                    if (i + 1 < args.length) token = args[++i];
                    break;
                case "--cluster-mode":
                    if (i + 1 < args.length) clusterMode = args[++i];
                    break;
                case "--help":
                case "-h":
                    printHelp();
                    return;
                default:
                    System.err.println("Unknown flag: " + args[i]);
                    System.exit(1);
            }
        }

        SidDBServer.startServer(bind, httpPort, wirePort, dataDir, token, clusterMode);
    }

    private static int runHealthcheck(String[] args) {
        String addr = "127.0.0.1:9090";
        for (int i = 1; i < args.length; i++) {
            if ("--addr".equals(args[i]) && i + 1 < args.length) {
                addr = args[++i];
            }
        }

        String host = "127.0.0.1";
        int port = 9090;
        int colon = addr.lastIndexOf(':');
        if (colon > 0) {
            host = addr.substring(0, colon);
            port = parseIntOrDefault(addr.substring(colon + 1), 9090);
        }

        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(host, port), 2000);
            System.out.println("healthy");
            return 0;
        } catch (Exception tcpEx) {
            try {
                URL url = new URL("http://" + host + ":" + port + "/healthz");
                HttpURLConnection conn = (HttpURLConnection) url.openConnection();
                conn.setConnectTimeout(2000);
                conn.setReadTimeout(2000);
                conn.setRequestMethod("GET");
                if (conn.getResponseCode() == 200) {
                    System.out.println("healthy");
                    return 0;
                }
            } catch (Exception ignored) {}
            System.err.println("unhealthy: " + tcpEx.getMessage());
            return 1;
        }
    }

    private static String envOrDefault(String key, String def) {
        String val = System.getenv(key);
        return (val != null && !val.trim().isEmpty()) ? val.trim() : def;
    }

    private static int parseIntOrDefault(String s, int def) {
        try {
            return Integer.parseInt(s.trim());
        } catch (Exception e) {
            return def;
        }
    }

    private static void printHelp() {
        System.out.println("SidDB CLI v" + VERSION);
        System.out.println("Usage:");
        System.out.println("  siddb start [--bind 0.0.0.0] [--port 9090] [--http-port 8080] [--data-dir <path>] [--token <secret>] [--cluster-mode single|multi]");
        System.out.println("  siddb healthcheck [--addr 127.0.0.1:9090]");
        System.out.println("  siddb version");
    }
}
