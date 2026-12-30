package com.swonal.mcbbridge;

import android.util.Base64;
import android.util.Log;

import org.json.JSONObject;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Loopback-only (127.0.0.1:8765) HTTP + RFC 6455 WebSocket server for Stage 2 MCB Bridge.
 */
public class LocalWsServer {
    private static final String TAG = "SwonalMcbBridge";
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    private final McbBridgeService service;
    private volatile boolean running = false;
    private ServerSocket serverSocket;
    private final CopyOnWriteArrayList<WsClient> clients = new CopyOnWriteArrayList<>();
    private ScheduledExecutorService ticker;
    private volatile long lastBroadcastMs = 0;

    public LocalWsServer(McbBridgeService service) {
        this.service = service;
    }

    public int clientCount() {
        return clients.size();
    }

    public void start() {
        running = true;
        new Thread(this::acceptLoop, "McbWsAccept").start();
        ticker = Executors.newSingleThreadScheduledExecutor();
        ticker.scheduleAtFixedRate(() -> {
            if (!clients.isEmpty()) {
                long now = System.currentTimeMillis();
                if (now - lastBroadcastMs >= 200) {
                    broadcastTelemetry(true);
                }
            }
        }, 250, 200, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        running = false;
        if (ticker != null) ticker.shutdownNow();
        try {
            if (serverSocket != null) serverSocket.close();
        } catch (IOException ignored) {}
        for (WsClient c : clients) c.close();
        clients.clear();
    }

    public void broadcastTelemetry(boolean force) {
        if (clients.isEmpty()) return;
        long now = System.currentTimeMillis();
        if (!force && (now - lastBroadcastMs) < 33) return;
        lastBroadcastMs = now;
        String payload = service.buildTelemetryJson();
        for (WsClient c : clients) c.sendText(payload);
    }

    public void broadcastHandleEvent(String action, JSONObject body) {
        if (clients.isEmpty()) return;
        try {
            JSONObject ev = new JSONObject();
            ev.put("type", "handle_event");
            ev.put("action", action);
            ev.put("timestamp", System.currentTimeMillis() / 1000.0);
            String payload = ev.toString();
            for (WsClient c : clients) c.sendText(payload);
        } catch (Throwable ignored) {}
    }

    public void broadcastSafetyEvent(String reason, String source, String message) {
        if (clients.isEmpty()) return;
        try {
            JSONObject ev = new JSONObject();
            ev.put("type", "safety_event");
            ev.put("reason", reason);
            ev.put("source", source);
            ev.put("message", message);
            ev.put("timestamp", System.currentTimeMillis() / 1000.0);
            String payload = ev.toString();
            for (WsClient c : clients) c.sendText(payload);
        } catch (Throwable ignored) {}
    }

    private void acceptLoop() {
        try {
            serverSocket = new ServerSocket(8765, 16, InetAddress.getByName("127.0.0.1"));
            Log.i(TAG, "Listening loopback-only on 127.0.0.1:8765 (Stage 2)");
            while (running) {
                Socket sock = serverSocket.accept();
                new Thread(() -> handleConnection(sock), "McbWsClient").start();
            }
        } catch (Throwable t) {
            if (running) Log.e(TAG, "ServerSocket error: " + t, t);
        }
    }

    private void handleConnection(Socket sock) {
        try {
            sock.setTcpNoDelay(true);
            InputStream in = sock.getInputStream();
            OutputStream out = sock.getOutputStream();

            String reqLine = readAsciiLine(in);
            if (reqLine == null) {
                sock.close();
                return;
            }
            String[] parts = reqLine.split(" ");
            String method = parts.length > 0 ? parts[0] : "GET";
            String rawPath = parts.length > 1 ? parts[1] : "/";
            int qIdx = rawPath.indexOf('?');
            String path = qIdx >= 0 ? rawPath.substring(0, qIdx) : rawPath;

            String wsKey = null;
            String upgrade = null;
            String line;
            while ((line = readAsciiLine(in)) != null && !line.isEmpty()) {
                int colon = line.indexOf(':');
                if (colon > 0) {
                    String k = line.substring(0, colon).trim().toLowerCase();
                    String v = line.substring(colon + 1).trim();
                    if ("sec-websocket-key".equals(k)) wsKey = v;
                    if ("upgrade".equals(k)) upgrade = v;
                }
            }

            if ("websocket".equalsIgnoreCase(upgrade) && wsKey != null && "/ws".equals(path)) {
                String accept = computeWsAccept(wsKey);
                String resp = "HTTP/1.1 101 Switching Protocols\r\n"
                        + "Upgrade: websocket\r\n"
                        + "Connection: Upgrade\r\n"
                        + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n";
                out.write(resp.getBytes(StandardCharsets.US_ASCII));
                out.flush();

                WsClient client = new WsClient(sock, out);
                clients.add(client);
                service.updateHeartbeat();
                Log.i(TAG, "WS client connected (total=" + clients.size() + ")");
                client.sendText(service.buildTelemetryJson());
                try {
                    readWsLoop(in, client);
                } finally {
                    clients.remove(client);
                    client.close();
                    Log.i(TAG, "WS client disconnected (total=" + clients.size() + ")");
                    if (clients.isEmpty() && (service.weightEnabled || !service.lastIsRacked)) {
                        service.triggerAsyncSafetyDisengage("WS_DISCONNECT", "All WebSocket clients disconnected while weight engaged");
                    }
                }
                return;
            }

            String body;
            int code = 200;
            if ("/health".equals(path)) {
                body = service.buildHealthJson();
            } else if ("/debug/mcb".equals(path)) {
                body = service.buildDebugMcbJson();
            } else if ("/api/motor/disable".equals(path) && "POST".equalsIgnoreCase(method)) {
                boolean ok = service.disableWeightConfirmed("HTTP_API_DISABLE");
                code = ok ? 200 : 503;
                body = new JSONObject()
                        .put("status", ok ? "ok" : "error")
                        .put("weight_enabled", service.weightEnabled)
                        .put("state", service.motorState)
                        .toString();
            } else if ("/api/motor/clear-fault".equals(path) && "POST".equalsIgnoreCase(method)) {
                boolean ok = service.clearFault();
                code = ok ? 200 : 409;
                body = new JSONObject()
                        .put("status", ok ? "ok" : "error")
                        .put("weight_enabled", service.weightEnabled)
                        .put("state", service.motorState)
                        .toString();
            } else {
                code = 404;
                body = "{\"detail\":\"Not found\"}";
            }
            byte[] bodyBytes = body.getBytes(StandardCharsets.UTF_8);
            String hdr = "HTTP/1.1 " + code + (code == 200 ? " OK" : " Error") + "\r\n"
                    + "Content-Type: application/json\r\n"
                    + "Content-Length: " + bodyBytes.length + "\r\n"
                    + "Connection: close\r\n\r\n";
            out.write(hdr.getBytes(StandardCharsets.US_ASCII));
            out.write(bodyBytes);
            out.flush();
            sock.close();
        } catch (Throwable t) {
            try { sock.close(); } catch (IOException ignored) {}
        }
    }

    private void readWsLoop(InputStream in, WsClient client) throws IOException {
        while (running && !client.closed) {
            int b1 = in.read();
            if (b1 < 0) break;
            int b2 = in.read();
            if (b2 < 0) break;
            int opcode = b1 & 0x0F;
            boolean masked = (b2 & 0x80) != 0;
            long len = b2 & 0x7F;
            if (len == 126) {
                int h = in.read(), l = in.read();
                if (h < 0 || l < 0) break;
                len = ((h & 0xFF) << 8) | (l & 0xFF);
            } else if (len == 127) {
                len = 0;
                for (int i = 0; i < 8; i++) {
                    int b = in.read();
                    if (b < 0) return;
                    len = (len << 8) | (b & 0xFF);
                }
            }
            if (len > 1024 * 1024) break;
            byte[] mask = new byte[4];
            if (masked && !readFully(in, mask)) break;
            byte[] payload = new byte[(int) len];
            if (len > 0 && !readFully(in, payload)) break;
            if (masked) {
                for (int i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
            }
            if (opcode == 0x8) break;
            else if (opcode == 0x9) client.sendFrame(0xA, payload);
            else if (opcode == 0x1) handleWsMessage(new String(payload, StandardCharsets.UTF_8), client);
        }
    }

    private void handleWsMessage(String text, WsClient client) {
        try {
            JSONObject data = new JSONObject(text);
            String type = data.optString("type", "");

            if ("ping".equals(type)) {
                service.updateHeartbeat();
                client.sendText("{\"type\":\"pong\"}");

            } else if ("disable_weight".equals(type)) {
                boolean ok = service.disableWeightConfirmed("WS_DISABLE");
                if (!ok) {
                    client.sendText(errorJson(type, "WEIGHT OFF not confirmed by board telemetry"));
                }

            } else if ("enable_weight".equals(type)) {
                String err = service.enableWeight();
                if (err != null) client.sendText(errorJson(type, err));

            } else if ("toggle_weight".equals(type)) {
                String err = service.toggleWeight();
                if (err != null) client.sendText(errorJson(type, err));

            } else if ("set_weight".equals(type)) {
                double w = data.optDouble("weight_lb", Double.NaN);
                String profile = data.optString("profile", "standard");
                int modPct = data.optInt("modifier_pct", 0);
                boolean reqDis = data.optBoolean("require_disengaged", false);
                String err = service.setTargetWeight(w, profile, modPct, reqDis);
                if (err != null) {
                    client.sendText(errorJson(type, err));
                } else if (reqDis) {
                    sendLoadApplied(client, type, data);
                }

            } else if ("set_accessory".equals(type)) {
                String acc = data.optString("accessory", "");
                boolean reqDis = data.optBoolean("require_disengaged", false);
                String err = service.setAccessory(acc, reqDis);
                if (err != null) {
                    client.sendText(errorJson(type, err));
                } else if (reqDis) {
                    sendLoadApplied(client, type, data);
                }

            } else if ("expect_accessory".equals(type)) {
                if (data.isNull("accessory")) {
                    service.expectedAccessory = null;
                } else {
                    service.expectedAccessory = data.optString("accessory", "").trim().toUpperCase();
                }
                JSONObject reply = new JSONObject();
                reply.put("type", "accessory_expectation");
                reply.put("accessory", service.activeAccessory);
                reply.put("expected_accessory", service.expectedAccessory == null ? JSONObject.NULL : service.expectedAccessory);
                reply.put("button_engage_held", service.isAccessoryPending() || service.stepLoadHold || service.offTonalStepHeld);
                reply.put("persisted", true);
                reply.put("request", data.isNull("request") ? JSONObject.NULL : data.optString("request", null));
                client.sendText(reply.toString());

            } else if ("hold_button_engage".equals(type)) {
                service.stepLoadHold = data.optBoolean("held", false);

            } else if ("off_tonal_step".equals(type)) {
                service.offTonalStepHeld = data.optBoolean("held", false);

            } else if ("reset_reps".equals(type)) {
                service.repCount = 0;
            }
        } catch (Throwable t) {
            Log.w(TAG, "WS message error: " + t.getMessage());
        }
    }

    private static void sendLoadApplied(WsClient client, String command, JSONObject reqData) {
        try {
            JSONObject ack = new JSONObject();
            ack.put("type", "load_applied");
            ack.put("command", command);
            String reqId = reqData.isNull("request") ? null : reqData.optString("request", null);
            ack.put("request", (reqId != null && !reqId.isEmpty() && reqId.length() <= 64) ? reqId : JSONObject.NULL);
            client.sendText(ack.toString());
        } catch (Throwable ignored) {}
    }

    private static String errorJson(String command, String message) {
        try {
            return new JSONObject()
                    .put("type", "error")
                    .put("command", command)
                    .put("message", message)
                    .toString();
        } catch (Throwable t) {
            return "{\"type\":\"error\",\"message\":\"Command failed\"}";
        }
    }

    private static String readAsciiLine(InputStream in) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(128);
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') break;
            if (b != '\r') baos.write(b);
            if (baos.size() > 8192) throw new IOException("Header line too long");
        }
        if (b == -1 && baos.size() == 0) return null;
        return new String(baos.toByteArray(), StandardCharsets.US_ASCII);
    }

    private static boolean readFully(InputStream in, byte[] buf) throws IOException {
        int off = 0;
        while (off < buf.length) {
            int n = in.read(buf, off, buf.length - off);
            if (n < 0) return false;
            off += n;
        }
        return true;
    }

    private static String computeWsAccept(String key) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-1");
        byte[] hash = md.digest((key + WS_GUID).getBytes(StandardCharsets.US_ASCII));
        return Base64.encodeToString(hash, Base64.NO_WRAP);
    }

    private static class WsClient {
        private final Socket sock;
        private final OutputStream out;
        volatile boolean closed = false;

        WsClient(Socket sock, OutputStream out) {
            this.sock = sock;
            this.out = out;
        }

        synchronized void sendText(String msg) {
            sendFrame(0x1, msg.getBytes(StandardCharsets.UTF_8));
        }

        synchronized void sendFrame(int opcode, byte[] data) {
            if (closed) return;
            try {
                out.write(0x80 | (opcode & 0x0F));
                int len = data.length;
                if (len < 126) {
                    out.write(len);
                } else if (len <= 65535) {
                    out.write(126);
                    out.write((len >> 8) & 0xFF);
                    out.write(len & 0xFF);
                } else {
                    out.write(127);
                    for (int i = 7; i >= 0; i--) {
                        out.write((int) ((len >>> (8 * i)) & 0xFF));
                    }
                }
                out.write(data);
                out.flush();
            } catch (IOException e) {
                close();
            }
        }

        void close() {
            closed = true;
            try { sock.close(); } catch (IOException ignored) {}
        }
    }
}
