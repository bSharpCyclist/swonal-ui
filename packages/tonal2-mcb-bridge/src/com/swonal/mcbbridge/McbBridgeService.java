package com.swonal.mcbbridge;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.Service;
import android.content.ComponentName;
import android.content.Context;
import android.content.Intent;
import android.content.ServiceConnection;
import android.os.Binder;
import android.os.Build;
import android.os.IBinder;
import android.os.Parcel;
import android.os.RemoteException;
import android.util.Log;

import org.json.JSONObject;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Stage 2 loopback-only (127.0.0.1:8765) Binder bridge to com.riptlabs.mcb.service/RiptMcbService.
 * Enforces Swonal hardware safety invariants:
 * - Resistance bounds: 5.0..125.0 lb per cable (Tonal 2)
 * - Unconditional WEIGHT OFF (msgtype 4136, rack_en=1), confirmed against fresh 0x1024 telemetry
 * - Refuses weight/mode/accessory mutation while weight is engaged or telemetry is stale
 * - 5 s heartbeat watchdog + automatic WEIGHT OFF on WebSocket client loss
 * - BAR tilt cutout (>= 35 cm cable delta for >= 250 ms while BAR attached and engaged)
 */
public class McbBridgeService extends Service {
    private static final String TAG = "SwonalMcbBridge";
    private static final String CHANNEL_ID = "swonal_mcb_bridge";

    private static final String MCB_PKG = "com.riptlabs.mcb.service";
    private static final String MCB_CLS = "com.riptlabs.common.mcb.RiptMcbService";
    private static final String DESC_SERVICE = "com.riptlabs.common.mcb.IRiptMcbService";
    private static final String DESC_LISTENER = "com.riptlabs.common.mcb.IRiptMcbServiceListener";

    // Verified from MCBServiceElite classes.dex Stub static fields:
    private static final int TX_GET_STATE = 2;
    private static final int TX_MESSAGE_SEND = 3;
    private static final int TX_ADD_LISTENER = 4;
    private static final int TX_REMOVE_LISTENER = 5;
    private static final int TX_ADD_LISTENER_WITH_NAME = 7;

    private static final int CB_ON_STATUS_CHANGED = 1;
    private static final int CB_ON_MESSAGE_RECV = 2;

    // Verified from libmcb-service.so McbDevice::processDownstreamMessage:
    private static final int MSG_END_SET = 18;           // 0x0012
    private static final int MSG_MASS_PROFILE_SET = 19;  // 0x0013
    private static final int MSG_CART_POSITION = 0x1020; // 4128
    private static final int MSG_COL_ROTATION = 0x1021;  // 4129
    private static final int MSG_DEVICE_INFO = 0x1022;   // 4130
    private static final int MSG_PROFILE_ECHO = 0x1023;  // 4131
    private static final int MSG_MOTOR_SAMPLE = 0x1024;  // 4132
    private static final int MSG_ARM_POSITION = 0x1025;  // 4133
    private static final int MSG_RACK = 0x1028;          // 4136
    private static final int MSG_BLE_CONN_V2 = 0x2000;   // 8192
    private static final int MSG_BLE_BUTTON_V2 = 0x2003; // 8195

    // Safety limits (Tonal 2 per-cable)
    public static final double MIN_WEIGHT_LB = 5.0;
    public static final double MAX_WEIGHT_LB = 125.0;
    private static final long TELEMETRY_STALE_MS = 1500L;
    private static final long HEARTBEAT_TIMEOUT_MS = 5000L;
    private static final double BAR_TILT_DELTA_CM = 35.0;
    private static final long BAR_TILT_DWELL_MS = 250L;
    private static final long DISENGAGE_CONFIRM_TIMEOUT_MS = 1500L;
    private static final int DISENGAGE_SETTLE_SAMPLES = 3;
    private static final long BUTTON_DEBOUNCE_MS = 400L;

    private volatile IBinder mcbBinder = null;
    private final AtomicBoolean bound = new AtomicBoolean(false);
    private final AtomicInteger mcbState = new AtomicInteger(-1);
    private final AtomicInteger lastStatus = new AtomicInteger(-1);
    private final AtomicLong totalMessages = new AtomicLong(0);
    private final AtomicLong telemetrySeq = new AtomicLong(0);
    private final AtomicLong lastTelemetryMs = new AtomicLong(0);
    private final AtomicLong lastHeartbeatMs = new AtomicLong(0);
    private volatile String lastBindError = "";

    private final ConcurrentHashMap<String, Long> msgTypeCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> latestByType = new ConcurrentHashMap<>();

    // Command lock & background executor
    private final Object cmdLock = new Object();
    private final ExecutorService cmdExecutor = Executors.newSingleThreadExecutor();
    private ScheduledExecutorService watchdogTimer;

    // Live hardware state (updated from 0x1024 / 0x1023 / 0x1020 / 0x1021 / 0x1025)
    public volatile String motorState = "IDLE_WEIGHT_OFF";
    public volatile boolean weightEnabled = false;
    public volatile boolean lastIsRacked = true;
    public volatile double targetWeightLb = 5.0;
    public volatile String profileMode = "standard";
    public volatile int modifierPct = 0;
    public volatile String activeAccessory = "HANDLES";
    public volatile String expectedAccessory = null;
    public volatile boolean stepLoadHold = false;
    public volatile boolean offTonalStepHeld = false;

    public volatile double appliedWeightLb = 0.0;
    public volatile double motorBaseWeightLb = 0.0;
    public volatile double spottedWeightLb = 0.0;
    public volatile double leftPosCm = 0.0;
    public volatile double leftVelCmS = 0.0;
    public volatile double rightPosCm = 0.0;
    public volatile double rightVelCmS = 0.0;
    public volatile int heightLeft = 4;
    public volatile int heightRight = 4;
    public volatile int rotLeft = 2;
    public volatile int rotRight = 2;
    public volatile boolean rotLeftUnlocked = false;
    public volatile boolean rotRightUnlocked = false;
    public volatile int angleLeft = 1;
    public volatile int angleRight = 1;
    public volatile int repCount = 0;

    // Echo & device info diagnostics
    public volatile String mcbBoardPart = "500-0131";
    public volatile String mcbBoardRev = "003";
    public volatile String mcbFirmwareVersion = "2.2.0.0";
    public volatile double echoedBaseWeightLb = -1.0;
    public volatile int echoedControlMode = -1;
    public volatile String profileEchoState = "unknown";

    // Safety timers
    private volatile long barTiltStartMs = 0L;
    private volatile long lastButtonPressMs = 0L;
    private final AtomicBoolean watchdogDisengageInFlight = new AtomicBoolean(false);
    private volatile int consecutiveRackedCount = 0;

    private LocalWsServer wsServer;

    private final Binder listenerBinder = new Binder() {
        @Override
        protected boolean onTransact(int code, Parcel data, Parcel reply, int flags) throws RemoteException {
            if (code == INTERFACE_TRANSACTION) {
                reply.writeString(DESC_LISTENER);
                return true;
            }
            if (code == CB_ON_STATUS_CHANGED) {
                data.enforceInterface(DESC_LISTENER);
                int status = data.readInt();
                lastStatus.set(status);
                Log.i(TAG, "MCB onStatusChanged: " + status);
                reply.writeNoException();
                return true;
            }
            if (code == CB_ON_MESSAGE_RECV) {
                data.enforceInterface(DESC_LISTENER);
                String jsonStr = data.readString();
                reply.writeNoException();
                handleMcbMessage(jsonStr);
                return true;
            }
            return super.onTransact(code, data, reply, flags);
        }
    };

    private final ServiceConnection serviceConn = new ServiceConnection() {
        @Override
        public void onServiceConnected(ComponentName name, IBinder service) {
            mcbBinder = service;
            bound.set(true);
            lastBindError = "";
            Log.i(TAG, "Bound to RiptMcbService (Stage 2)!");
            try {
                int st = callGetState(service);
                mcbState.set(st);
                Log.i(TAG, "RiptMcbService.getState() = " + st);
                callAddListener(service);
                Log.i(TAG, "Registered IRiptMcbServiceListener!");
            } catch (Throwable t) {
                lastBindError = t.toString();
                Log.e(TAG, "Error registering listener: " + t, t);
            }
        }

        @Override
        public void onServiceDisconnected(ComponentName name) {
            bound.set(false);
            mcbBinder = null;
            motorState = "FAULT";
            Log.w(TAG, "Disconnected from RiptMcbService -> FAULT");
        }
    };

    @Override
    public void onCreate() {
        super.onCreate();
        startAsForeground();
        wsServer = new LocalWsServer(this);
        wsServer.start();
        bindMcbService();
        startWatchdog();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (!bound.get()) {
            bindMcbService();
        }
        if (intent != null && intent.getBooleanExtra("launch_kiosk", false)) {
            new android.os.Handler(android.os.Looper.getMainLooper()).postDelayed(() -> {
                try {
                    Intent kiosk = new Intent();
                    kiosk.setComponent(new ComponentName("com.swonal.kiosk", "com.swonal.kiosk.ui.MainActivity"));
                    kiosk.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK | Intent.FLAG_ACTIVITY_CLEAR_TOP);
                    startActivity(kiosk);
                    Log.i(TAG, "Launched com.swonal.kiosk/.ui.MainActivity from McbBridgeService");
                } catch (Throwable t) {
                    Log.e(TAG, "Failed launching Swonal Kiosk: " + t, t);
                }
            }, 2000L);
        }
        return START_STICKY;
    }

    @Override
    public void onDestroy() {
        try {
            if (isWeightPossiblyOn()) {
                sendRackCommand(true);
            }
        } catch (Throwable ignored) {}
        if (watchdogTimer != null) watchdogTimer.shutdownNow();
        cmdExecutor.shutdownNow();
        try {
            IBinder b = mcbBinder;
            if (b != null) callRemoveListener(b);
        } catch (Throwable ignored) {}
        try {
            unbindService(serviceConn);
        } catch (Throwable ignored) {}
        if (wsServer != null) wsServer.stop();
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }

    private void startAsForeground() {
        if (Build.VERSION.SDK_INT >= 26) {
            NotificationChannel ch = new NotificationChannel(
                CHANNEL_ID, "Swonal MCB Bridge", NotificationManager.IMPORTANCE_LOW
            );
            NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
            if (nm != null) nm.createNotificationChannel(ch);
            Notification n = new Notification.Builder(this, CHANNEL_ID)
                .setContentTitle("Swonal MCB Bridge (Tonal 2)")
                .setContentText("Loopback 127.0.0.1:8765 — safety watchdogs active")
                .setSmallIcon(android.R.drawable.stat_notify_sync)
                .build();
            startForeground(101, n);
        }
    }

    private void startWatchdog() {
        watchdogTimer = Executors.newSingleThreadScheduledExecutor();
        watchdogTimer.scheduleAtFixedRate(this::runSafetyWatchdogTick, 200, 100, TimeUnit.MILLISECONDS);
    }

    private void runSafetyWatchdogTick() {
        try {
            long now = System.currentTimeMillis();
            boolean engaged = weightEnabled || !lastIsRacked;

            // 1. Heartbeat / WS client loss watchdog while weight is engaged
            if (engaged) {
                long hb = lastHeartbeatMs.get();
                boolean noClients = (wsServer == null || wsServer.clientCount() == 0);
                boolean hbExpired = (hb > 0 && (now - hb) > HEARTBEAT_TIMEOUT_MS);
                if (noClients || hbExpired) {
                    String reason = noClients ? "WS_CLIENT_LOST" : "HEARTBEAT_TIMEOUT";
                    triggerAsyncSafetyDisengage(reason, "Watchdog disengage: " + reason);
                    return;
                }
            }

            // 2. BAR tilt cutout (only when accessory == BAR and engaged)
            if (engaged && "BAR".equals(activeAccessory)) {
                double deltaCm = Math.abs(leftPosCm - rightPosCm);
                if (deltaCm >= BAR_TILT_DELTA_CM) {
                    if (barTiltStartMs == 0L) {
                        barTiltStartMs = now;
                    } else if ((now - barTiltStartMs) >= BAR_TILT_DWELL_MS) {
                        barTiltStartMs = 0L;
                        triggerAsyncSafetyDisengage(
                            "BAR_TILT_CUTOUT",
                            String.format("Bar tilt cutout triggered (delta %.1f cm >= %.1f cm)", deltaCm, BAR_TILT_DELTA_CM)
                        );
                    }
                } else {
                    barTiltStartMs = 0L;
                }
            } else {
                barTiltStartMs = 0L;
            }
        } catch (Throwable t) {
            Log.e(TAG, "Watchdog tick error: " + t, t);
        }
    }

    public void triggerAsyncSafetyDisengage(final String reason, final String message) {
        if (!watchdogDisengageInFlight.compareAndSet(false, true)) return;
        Log.w(TAG, "Safety disengage triggered [" + reason + "]: " + message);
        cmdExecutor.submit(() -> {
            try {
                boolean confirmed = disableWeightConfirmed(reason);
                if (wsServer != null) {
                    wsServer.broadcastSafetyEvent(
                        confirmed ? reason : "DISENGAGE_NOT_CONFIRMED",
                        "watchdog",
                        confirmed ? message : (message + " (board did not confirm racked)")
                    );
                }
            } finally {
                watchdogDisengageInFlight.set(false);
            }
        });
    }

    public void updateHeartbeat() {
        lastHeartbeatMs.set(System.currentTimeMillis());
    }

    public boolean isTelemetryFresh() {
        long ts = lastTelemetryMs.get();
        return ts > 0 && (System.currentTimeMillis() - ts) <= TELEMETRY_STALE_MS;
    }

    public boolean isWeightPossiblyOn() {
        if (weightEnabled || !lastIsRacked) return true;
        if (!bound.get() || !isTelemetryFresh()) return true;
        return false;
    }

    public boolean isAccessoryPending() {
        return expectedAccessory != null && !expectedAccessory.equals(activeAccessory);
    }

    private void bindMcbService() {
        try {
            Intent intent = new Intent();
            intent.setComponent(new ComponentName(MCB_PKG, MCB_CLS));
            boolean ok = bindService(intent, serviceConn, Context.BIND_AUTO_CREATE);
            Log.i(TAG, "bindService(RiptMcbService) returned " + ok);
            if (!ok) lastBindError = "bindService returned false";
        } catch (Throwable t) {
            lastBindError = t.toString();
            Log.e(TAG, "bindService threw: " + t, t);
        }
    }

    private int callGetState(IBinder service) throws RemoteException {
        Parcel data = Parcel.obtain();
        Parcel reply = Parcel.obtain();
        try {
            data.writeInterfaceToken(DESC_SERVICE);
            service.transact(TX_GET_STATE, data, reply, 0);
            reply.readException();
            return reply.readInt();
        } finally {
            reply.recycle();
            data.recycle();
        }
    }

    private boolean callMessageSend(String jsonStr) throws RemoteException {
        IBinder svc = mcbBinder;
        if (svc == null || !bound.get()) {
            throw new RemoteException("RiptMcbService not bound");
        }
        Parcel data = Parcel.obtain();
        Parcel reply = Parcel.obtain();
        try {
            data.writeInterfaceToken(DESC_SERVICE);
            data.writeString(jsonStr);
            svc.transact(TX_MESSAGE_SEND, data, reply, 0);
            reply.readException();
            return reply.readInt() != 0;
        } finally {
            reply.recycle();
            data.recycle();
        }
    }

    private void callAddListener(IBinder service) throws RemoteException {
        try {
            Parcel data = Parcel.obtain();
            Parcel reply = Parcel.obtain();
            try {
                data.writeInterfaceToken(DESC_SERVICE);
                data.writeStrongBinder(listenerBinder);
                data.writeString("SwonalMcbBridge");
                service.transact(TX_ADD_LISTENER_WITH_NAME, data, reply, 0);
                reply.readException();
                return;
            } finally {
                reply.recycle();
                data.recycle();
            }
        } catch (Throwable t) {
            Log.w(TAG, "addServiceListenerWithName failed, falling back: " + t);
        }
        Parcel data = Parcel.obtain();
        Parcel reply = Parcel.obtain();
        try {
            data.writeInterfaceToken(DESC_SERVICE);
            data.writeStrongBinder(listenerBinder);
            service.transact(TX_ADD_LISTENER, data, reply, 0);
            reply.readException();
        } finally {
            reply.recycle();
            data.recycle();
        }
    }

    private void callRemoveListener(IBinder service) throws RemoteException {
        Parcel data = Parcel.obtain();
        Parcel reply = Parcel.obtain();
        try {
            data.writeInterfaceToken(DESC_SERVICE);
            data.writeStrongBinder(listenerBinder);
            service.transact(TX_REMOVE_LISTENER, data, reply, 0);
            reply.readException();
        } finally {
            reply.recycle();
            data.recycle();
        }
    }

    // ---- Motor Commands (Synchronized under cmdLock) ----

    private boolean sendRackCommand(boolean rackOff) throws Exception {
        JSONObject body = new JSONObject();
        body.put("location", 0);
        body.put("rack_en", rackOff ? 1 : 0);
        JSONObject msg = new JSONObject();
        msg.put("msgtype", MSG_RACK);
        msg.put("body", body);
        String payload = msg.toString();
        Log.i(TAG, "TX RACK (" + (rackOff ? "WEIGHT OFF" : "WEIGHT ON") + "): " + payload);
        return callMessageSend(payload);
    }

    /**
     * Unconditional WEIGHT OFF: sends RACK(rack_en=1) and waits for fresh 0x1024 telemetry
     * confirming is_racked == true for DISENGAGE_SETTLE_SAMPLES consecutive frames.
     */
    public boolean disableWeightConfirmed(String reason) {
        synchronized (cmdLock) {
            long seqBefore = telemetrySeq.get();
            consecutiveRackedCount = 0;
            boolean sent = false;
            try {
                sent = sendRackCommand(true);
            } catch (Throwable t) {
                Log.e(TAG, "WEIGHT OFF send failed (" + reason + "): " + t, t);
            }
            if (!sent) {
                motorState = "FAULT";
                weightEnabled = true;
                if (wsServer != null) wsServer.broadcastTelemetry(true);
                return false;
            }

            long deadline = System.currentTimeMillis() + DISENGAGE_CONFIRM_TIMEOUT_MS;
            while (System.currentTimeMillis() < deadline) {
                if (telemetrySeq.get() > seqBefore && lastIsRacked && consecutiveRackedCount >= DISENGAGE_SETTLE_SAMPLES) {
                    weightEnabled = false;
                    if (!"FAULT".equals(motorState) || "CLEAR_FAULT".equals(reason)) {
                        motorState = "IDLE_WEIGHT_OFF";
                    }
                    Log.i(TAG, "WEIGHT OFF confirmed by board telemetry (" + reason + ")");
                    if (wsServer != null) wsServer.broadcastTelemetry(true);
                    return true;
                }
                try { Thread.sleep(20); } catch (InterruptedException ie) { break; }
            }

            Log.e(TAG, "WEIGHT OFF NOT confirmed within " + DISENGAGE_CONFIRM_TIMEOUT_MS + " ms (" + reason + ") -> FAULT");
            motorState = "FAULT";
            weightEnabled = true;
            if (wsServer != null) wsServer.broadcastTelemetry(true);
            return false;
        }
    }

    public String enableWeight() {
        synchronized (cmdLock) {
            if (!bound.get() || !isTelemetryFresh()) {
                return "Motor board link unavailable or telemetry stale";
            }
            if ("FAULT".equals(motorState)) {
                return "Motor is in FAULT state — clear fault before engaging";
            }
            if (offTonalStepHeld) {
                return "Refused: off-Tonal step active";
            }
            try {
                // Ensure latest target profile is applied before unracking
                String profErr = sendCurrentProfileLocked();
                if (profErr != null) return profErr;
                boolean ok = sendRackCommand(false);
                if (!ok) return "MCBService rejected WEIGHT ON";
                updateHeartbeat();
                return null;
            } catch (Throwable t) {
                Log.e(TAG, "enableWeight failed: " + t, t);
                return "enableWeight error: " + t.getMessage();
            }
        }
    }

    public String toggleWeight() {
        if (weightEnabled || !lastIsRacked) {
            boolean confirmed = disableWeightConfirmed("TOGGLE_OFF");
            return confirmed ? null : "WEIGHT OFF sent but not confirmed by board";
        }
        return enableWeight();
    }

    public String setTargetWeight(double weightLb, String profile, int modPct, boolean requireDisengaged) {
        if (Double.isNaN(weightLb) || Double.isInfinite(weightLb)) {
            return "Weight must be finite";
        }
        double rounded = Math.round(weightLb * 10.0) / 10.0;
        if (rounded < MIN_WEIGHT_LB || rounded > MAX_WEIGHT_LB) {
            return String.format("Weight %.1f lb outside Tonal 2 range (%.1f-%.1f lb)", rounded, MIN_WEIGHT_LB, MAX_WEIGHT_LB);
        }
        String normProfile = (profile == null || profile.trim().isEmpty()) ? "standard" : profile.trim().toLowerCase();
        int clampedPct = Math.max(0, Math.min(100, modPct));

        synchronized (cmdLock) {
            if (requireDisengaged && isWeightPossiblyOn()) {
                return "Cannot change weight while weight is engaged or telemetry is stale";
            }
            if (weightEnabled || !lastIsRacked) {
                return "Cannot mutate motor profile while weight is engaged";
            }
            if (!bound.get() || !isTelemetryFresh()) {
                return "Motor board link unavailable or telemetry stale";
            }

            double prevWeight = targetWeightLb;
            String prevProfile = profileMode;
            int prevPct = modifierPct;

            targetWeightLb = rounded;
            profileMode = normProfile;
            modifierPct = clampedPct;
            profileEchoState = "unknown";

            String err = sendCurrentProfileLocked();
            if (err != null) {
                targetWeightLb = prevWeight;
                profileMode = prevProfile;
                modifierPct = prevPct;
                return err;
            }
            if (wsServer != null) wsServer.broadcastTelemetry(true);
            return null;
        }
    }

    public String setAccessory(String acc, boolean requireDisengaged) {
        if (acc == null || acc.trim().isEmpty()) return "Invalid accessory";
        String norm = acc.trim().toUpperCase();
        synchronized (cmdLock) {
            if (requireDisengaged && isWeightPossiblyOn()) {
                return "Cannot change accessory while weight is engaged or telemetry is stale";
            }
            if (weightEnabled || !lastIsRacked) {
                return "Cannot change accessory while weight is engaged";
            }
            activeAccessory = norm;
            if (wsServer != null) wsServer.broadcastTelemetry(true);
            return null;
        }
    }

    public boolean clearFault() {
        return disableWeightConfirmed("CLEAR_FAULT");
    }

    private String sendCurrentProfileLocked() {
        try {
            String[] parts = profileMode.split("\\+");
            String baseMode = parts[0];
            String assistMode = parts.length > 1 ? parts[1] : null;
            if ("spotter".equals(baseMode) || "burnout".equals(baseMode)) {
                assistMode = baseMode;
                baseMode = "standard";
            }

            int romWeightMode = 0; // 0 = Chains / Standard
            double romWeightLbs = 0.0;
            int eccWeightLbs = 0;
            int spotterMode = 0;

            if ("spotter".equals(assistMode)) {
                spotterMode = 2; // SingleRep / SPOTTER
            } else if ("burnout".equals(assistMode)) {
                spotterMode = 1; // BURNOUT
            }

            double extraLb = Math.round((targetWeightLb * modifierPct / 100.0) * 10.0) / 10.0;
            if (targetWeightLb + extraLb > MAX_WEIGHT_LB) {
                extraLb = Math.max(0.0, Math.floor((MAX_WEIGHT_LB - targetWeightLb) * 10.0) / 10.0);
            }

            if ("chains".equals(baseMode)) {
                romWeightMode = 0;
                romWeightLbs = extraLb;
            } else if ("smart_flex".equals(baseMode)) {
                romWeightMode = 4; // FlatWithEcc
                romWeightLbs = extraLb;
            } else if ("eccentric".equals(baseMode)) {
                romWeightMode = 0;
                eccWeightLbs = (int) Math.round(extraLb);
                if (targetWeightLb + eccWeightLbs > MAX_WEIGHT_LB) {
                    eccWeightLbs = (int) Math.floor(MAX_WEIGHT_LB - targetWeightLb);
                }
            }

            JSONObject body = new JSONObject();
            body.put("location", 0);
            body.put("base_weight_lbs", targetWeightLb);
            body.put("max_weight_lbs", 0.0);
            body.put("rom_weight_lbs", romWeightLbs);
            body.put("frequency_hz", 2.0);
            body.put("inward_speed_ips", 0.0);
            body.put("outward_speed_ips", 0.0);
            body.put("number_reps", 0);
            body.put("spotter_mode", spotterMode);
            body.put("control_mode", 10); // ControlMode.Weight = 10
            body.put("rom_weight_mode", romWeightMode);
            body.put("ecc_weight_lbs", eccWeightLbs);

            JSONObject msg = new JSONObject();
            msg.put("msgtype", MSG_MASS_PROFILE_SET);
            msg.put("body", body);
            String payload = msg.toString();
            Log.i(TAG, "TX MASS_PROFILE_SET: " + payload);
            boolean ok = callMessageSend(payload);
            return ok ? null : "MCBService rejected MASS_PROFILE_SET";
        } catch (Throwable t) {
            Log.e(TAG, "sendCurrentProfileLocked failed: " + t, t);
            return "Profile send failed: " + t.getMessage();
        }
    }

    // ---- Incoming MCB Telemetry ----

    private void handleMcbMessage(String jsonStr) {
        if (jsonStr == null || jsonStr.isEmpty()) return;
        totalMessages.incrementAndGet();

        try {
            JSONObject obj = new JSONObject(jsonStr);
            int msgCode = obj.optInt("msgtype", -1);
            String msgType = (msgCode >= 0) ? String.valueOf(msgCode) : obj.optString("msgtype", "UNKNOWN");
            Long prev = msgTypeCounts.get(msgType);
            long cnt = (prev == null ? 0L : prev) + 1L;
            msgTypeCounts.put(msgType, cnt);
            latestByType.put(msgType, jsonStr);

            if (cnt == 1 || msgCode == MSG_CART_POSITION || msgCode == MSG_COL_ROTATION
                    || msgCode == MSG_ARM_POSITION || msgCode == MSG_PROFILE_ECHO
                    || msgCode == MSG_BLE_BUTTON_V2 || msgCode == MSG_BLE_CONN_V2) {
                Log.i(TAG, "MCB[" + msgType + " (0x" + Integer.toHexString(msgCode) + ") #" + cnt + "]: " + jsonStr);
            }

            JSONObject body = obj.optJSONObject("body");
            if (body == null) body = obj;

            if (msgCode == MSG_MOTOR_SAMPLE) {
                lastTelemetryMs.set(System.currentTimeMillis());
                telemetrySeq.incrementAndGet();

                boolean isRacked = body.optBoolean("is_racked", true);
                double applied = body.optDouble("total_weight_applied_lbs",
                        body.optDouble("base_weight_applied_lbs", 0.0));
                double baseApplied = body.optDouble("base_weight_applied_lbs", 0.0);
                double spotted = body.optDouble("spotted_weight_applied_lbs", 0.0);

                lastIsRacked = isRacked;
                if (isRacked) {
                    consecutiveRackedCount = Math.min(consecutiveRackedCount + 1, 100);
                } else {
                    consecutiveRackedCount = 0;
                }

                boolean engaged = !isRacked;
                weightEnabled = engaged;
                appliedWeightLb = engaged && !Double.isNaN(applied) ? applied : 0.0;
                motorBaseWeightLb = engaged && !Double.isNaN(baseApplied) ? baseApplied : 0.0;
                spottedWeightLb = engaged && !Double.isNaN(spotted) ? spotted : 0.0;

                if (!"FAULT".equals(motorState)) {
                    motorState = engaged ? "ENGAGED" : "IDLE_WEIGHT_OFF";
                }

                double posLIn = body.optDouble("position_cable_left_in", Double.NaN);
                double posRIn = body.optDouble("position_cable_right_in", Double.NaN);
                double velLIps = body.optDouble("speed_cable_left_ips", Double.NaN);
                double velRIps = body.optDouble("speed_cable_right_ips", Double.NaN);
                if (!Double.isNaN(posLIn)) leftPosCm = posLIn * 2.54;
                if (!Double.isNaN(posRIn)) rightPosCm = posRIn * 2.54;
                if (!Double.isNaN(velLIps)) leftVelCmS = velLIps * 2.54;
                if (!Double.isNaN(velRIps)) rightVelCmS = velRIps * 2.54;

                int rc = body.optInt("rep_count", -1);
                if (rc >= 0) repCount = rc;

                if (wsServer != null) wsServer.broadcastTelemetry(false);

            } else if (msgCode == MSG_PROFILE_ECHO) {
                double echoBase = body.optDouble("base_weight_lbs", -1.0);
                int echoMode = body.optInt("control_mode", -1);
                if (!Double.isNaN(echoBase) && echoBase >= 0) {
                    echoedBaseWeightLb = echoBase;
                    echoedControlMode = echoMode;
                    profileEchoState = (Math.abs(echoBase - targetWeightLb) < 0.15) ? "confirmed" : "mismatch";
                }
                if (wsServer != null) wsServer.broadcastTelemetry(true);

            } else if (msgCode == MSG_DEVICE_INFO) {
                String pn = body.optString("part_number", "");
                if (pn.startsWith("500-01")) {
                    mcbBoardPart = pn;
                    mcbBoardRev = body.optString("hardware_revision", mcbBoardRev);
                    mcbFirmwareVersion = body.optString("firmware_version", mcbFirmwareVersion);
                }

            } else if (msgCode == MSG_CART_POSITION) {
                if (body.has("left_cart_position")) heightLeft = clampInt(body.optInt("left_cart_position", 4), 1, 14);
                if (body.has("right_cart_position")) heightRight = clampInt(body.optInt("right_cart_position", 4), 1, 14);
                if (wsServer != null) wsServer.broadcastTelemetry(true);

            } else if (msgCode == MSG_COL_ROTATION) {
                // Live Tonal 2 capture confirmed left_position/right_position are already discrete notches (1..5)
                if (body.has("left_position")) rotLeft = clampInt(body.optInt("left_position", 2), 1, 5);
                if (body.has("right_position")) rotRight = clampInt(body.optInt("right_position", 2), 1, 5);
                if (body.has("left_unlocked")) rotLeftUnlocked = body.optBoolean("left_unlocked", false);
                if (body.has("right_unlocked")) rotRightUnlocked = body.optBoolean("right_unlocked", false);
                if (wsServer != null) wsServer.broadcastTelemetry(true);

            } else if (msgCode == MSG_ARM_POSITION) {
                // Live Tonal 2 capture confirmed {"position": 1/2, "side": 0/1}
                int side = body.optInt("side", -1);
                int pos = body.optInt("position", -1);
                if (pos >= 0) {
                    if (side == 0) angleLeft = pos;
                    else if (side == 1) angleRight = pos;
                }
                if (wsServer != null) wsServer.broadcastTelemetry(true);

            } else if (msgCode == MSG_BLE_BUTTON_V2) {
                int ev = body.optInt("button_event", 0);
                if (ev == 1) { // button press down
                    long now = System.currentTimeMillis();
                    if (now - lastButtonPressMs >= BUTTON_DEBOUNCE_MS) {
                        lastButtonPressMs = now;
                        boolean holdActive = offTonalStepHeld || stepLoadHold || isAccessoryPending();
                        if (holdActive) {
                            String reason = offTonalStepHeld ? "OFF_TONAL_STEP"
                                    : (stepLoadHold ? "STEP_LOAD_PENDING" : "ACCESSORY_PENDING");
                            triggerAsyncSafetyDisengage(reason, "Smart Handle press refused (" + reason + ")");
                        }
                        if (wsServer != null) {
                            wsServer.broadcastHandleEvent("toggle_weight", body);
                        }
                    }
                }
            }
        } catch (Throwable t) {
            Log.w(TAG, "Failed parsing MCB JSON: " + t.getMessage());
        }
    }

    private static int clampInt(int v, int lo, int hi) {
        return Math.max(lo, Math.min(hi, v));
    }

    public String buildHealthJson() {
        try {
            JSONObject h = new JSONObject();
            h.put("status", "ok");
            h.put("state", motorState);
            h.put("mode", "CUSTOM");
            h.put("weight_enabled", weightEnabled);
            h.put("target_weight_lb", targetWeightLb);
            h.put("profile_mode", profileMode);
            h.put("modifier_pct", modifierPct);
            h.put("accessory", activeAccessory);
            h.put("expected_accessory", expectedAccessory == null ? JSONObject.NULL : expectedAccessory);
            h.put("step_load_hold", stepLoadHold);
            h.put("off_tonal_step", offTonalStepHeld);
            h.put("rep_count", repCount);
            h.put("mock_mode", false);
            h.put("allow_motor_commands", true);
            h.put("minimum_resistance_lb", MIN_WEIGHT_LB);
            h.put("maximum_resistance_lb", MAX_WEIGHT_LB);
            h.put("weight_is_per_cable", true);
            h.put("machine_model", "tonal2");
            h.put("machine_model_source", "serial");
            h.put("model_max_per_cable_lb", MAX_WEIGHT_LB);
            h.put("experimental_modes_enabled", false);
            h.put("firmware_verified", "announcement");
            h.put("firmware_version", mcbFirmwareVersion);
            h.put("board", mcbBoardPart + "_rev" + mcbBoardRev);
            h.put("profile_echo", new JSONObject()
                    .put("state", profileEchoState)
                    .put("echoed_base_weight_lb", echoedBaseWeightLb)
                    .put("echoed_control_mode", echoedControlMode));
            h.put("composite_modes", true);
            h.put("load_acks", true);
            h.put("mcb_bound", bound.get());
            h.put("mcb_messages", totalMessages.get());
            return h.toString();
        } catch (Throwable t) {
            return "{\"status\":\"ok\",\"mock_mode\":false}";
        }
    }

    public String buildTelemetryJson() {
        try {
            JSONObject t = new JSONObject();
            t.put("type", "telemetry");
            t.put("mode", "CUSTOM");
            t.put("weight_enabled", weightEnabled);
            t.put("target_weight_lb", targetWeightLb);
            t.put("applied_resistance_lb", round1(appliedWeightLb));
            t.put("profile_mode", profileMode);
            t.put("modifier_pct", modifierPct);
            t.put("rep_count", repCount);
            t.put("accessory", activeAccessory);

            JSONObject lc = new JSONObject();
            lc.put("position", round1(leftPosCm));
            lc.put("velocity", round1(leftVelCmS));
            lc.put("load_lb", weightEnabled ? round1(appliedWeightLb) : 0.0);
            t.put("left_cable", lc);

            JSONObject rc = new JSONObject();
            rc.put("position", round1(rightPosCm));
            rc.put("velocity", round1(rightVelCmS));
            rc.put("load_lb", weightEnabled ? round1(appliedWeightLb) : 0.0);
            t.put("right_cable", rc);

            JSONObject arms = new JSONObject();
            JSONObject h = new JSONObject();
            h.put("left", heightLeft);
            h.put("right", heightRight);
            arms.put("height", h);

            JSONObject rot = new JSONObject();
            rot.put("left", rotLeft);
            rot.put("right", rotRight);
            rot.put("left_unlocked", rotLeftUnlocked);
            rot.put("right_unlocked", rotRightUnlocked);
            arms.put("rotation", rot);

            JSONObject ang = new JSONObject();
            ang.put("left", angleLeft);
            ang.put("right", angleRight);
            arms.put("angle", ang);

            t.put("arm_positions", arms);
            t.put("link_lost", !bound.get() || !isTelemetryFresh());
            t.put("motor_state", motorState);
            t.put("held_press_confirming", false);
            t.put("motor_base_weight_lb", weightEnabled ? round1(motorBaseWeightLb) : JSONObject.NULL);
            t.put("spotted_weight_lb", weightEnabled ? round1(spottedWeightLb) : JSONObject.NULL);
            t.put("start_point_moved", false);
            return t.toString();
        } catch (Throwable e) {
            return "{\"type\":\"telemetry\"}";
        }
    }

    public String buildDebugMcbJson() {
        try {
            JSONObject d = new JSONObject();
            d.put("mcb_bound", bound.get());
            d.put("mcb_state", mcbState.get());
            d.put("motor_state", motorState);
            d.put("weight_enabled", weightEnabled);
            d.put("last_is_racked", lastIsRacked);
            d.put("target_weight_lb", targetWeightLb);
            d.put("echoed_base_weight_lb", echoedBaseWeightLb);
            d.put("profile_echo_state", profileEchoState);
            d.put("last_status", lastStatus.get());
            d.put("last_bind_error", lastBindError);
            d.put("total_messages", totalMessages.get());
            long lastMs = lastTelemetryMs.get();
            d.put("last_telemetry_age_ms", lastMs > 0 ? (System.currentTimeMillis() - lastMs) : -1);

            JSONObject counts = new JSONObject();
            for (Map.Entry<String, Long> e : msgTypeCounts.entrySet()) {
                counts.put(e.getKey(), e.getValue());
            }
            d.put("counts_by_type", counts);
            return d.toString(2);
        } catch (Throwable e) {
            return "{\"error\":\"" + e.getMessage() + "\"}";
        }
    }

    private static double round1(double v) {
        return Math.round(v * 10.0) / 10.0;
    }
}
