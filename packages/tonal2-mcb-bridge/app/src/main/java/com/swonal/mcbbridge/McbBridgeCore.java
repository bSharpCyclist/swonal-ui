package com.swonal.mcbbridge;

import org.json.JSONObject;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Pure-Java Tonal 2 MCB protocol translator and hardware safety state machine.
 *
 * <p>Enforces Swonal's hardware safety invariants independently of Android's Service/Binder runtime
 * so every invariant is deterministically unit-tested on the JVM:
 * <ul>
 *   <li>Resistance bounds: 5.0..125.0 lb per cable (Tonal 2), including mode extra load.</li>
 *   <li>Unconditional WEIGHT OFF ({@code msgtype=4136, rack_en=1}), confirmed only after
 *       {@link #DISENGAGE_SETTLE_SAMPLES} consecutive fresh {@code 0x1024} frames reporting
 *       {@code is_racked=true} arriving after the command was transmitted.</li>
 *   <li>Never clears {@code FAULT} or reports {@code IDLE_WEIGHT_OFF} when disengage is
 *       unconfirmed or interrupted; stays in {@code FAULT} with {@code weightEnabled=true}.</li>
 *   <li>Refuses weight/mode/accessory mutations while weight is engaged, in {@code FAULT},
 *       or while telemetry is stale/unbound.</li>
 *   <li>Monotonic-clock watchdogs: 5 s heartbeat timeout, WebSocket client loss disengage,
 *       and BAR tilt cutout ({@code >= 35 cm} cable delta for {@code >= 250 ms}).</li>
 *   <li>Smart Handle button hold enforcement: holds block engaging from OFF, never WEIGHT OFF.</li>
 * </ul>
 */
public class McbBridgeCore {
    // Verified from libmcb-service.so McbDevice::processDownstreamMessage
    public static final int MSG_END_SET = 18;           // 0x0012
    public static final int MSG_MASS_PROFILE_SET = 19;  // 0x0013
    public static final int MSG_CART_POSITION = 0x1020; // 4128
    public static final int MSG_COL_ROTATION = 0x1021;  // 4129
    public static final int MSG_DEVICE_INFO = 0x1022;   // 4130
    public static final int MSG_PROFILE_ECHO = 0x1023;  // 4131
    public static final int MSG_MOTOR_SAMPLE = 0x1024;  // 4132
    public static final int MSG_ARM_POSITION = 0x1025;  // 4133
    public static final int MSG_RACK = 0x1028;          // 4136
    public static final int MSG_BLE_CONN_V2 = 0x2000;   // 8192
    public static final int MSG_BLE_BUTTON_V2 = 0x2003; // 8195

    // Hardware safety limits (Tonal 2 per-cable)
    public static final double MIN_WEIGHT_LB = 5.0;
    public static final double MAX_WEIGHT_LB = 125.0;
    public static final long TELEMETRY_STALE_MS = 1500L;
    public static final long HEARTBEAT_TIMEOUT_MS = 5000L;
    public static final double BAR_TILT_DELTA_CM = 35.0;
    public static final long BAR_TILT_DWELL_MS = 250L;
    public static final long DISENGAGE_CONFIRM_TIMEOUT_MS = 1500L;
    public static final int DISENGAGE_SETTLE_SAMPLES = 3;
    public static final long BUTTON_DEBOUNCE_MS = 400L;

    public interface Transport {
        boolean isBound();
        boolean sendJson(String jsonPayload) throws Exception;
    }

    public interface Clock {
        /** Monotonic clock in milliseconds (immune to NTP wall-clock jumps). */
        long elapsedRealtimeMs();

        /** Wall-clock epoch milliseconds for outbound event timestamps. */
        long epochMillis();

        void sleepMs(long ms) throws InterruptedException;
    }

    public interface Events {
        void onTelemetryUpdated(boolean force);
        void onHandleEvent(String action, JSONObject body);
        void onSafetyEvent(String reason, String source, String message);
        int activeClientCount();
        void scheduleAsyncSafetyDisengage(String reason, String message);
    }

    public interface SleepController {
        boolean isNativeSleepAvailable();
        boolean sleepNow();

        SleepController UNSUPPORTED = new SleepController() {
            @Override
            public boolean isNativeSleepAvailable() {
                return false;
            }

            @Override
            public boolean sleepNow() {
                return false;
            }
        };
    }

    private final Transport transport;
    private final Clock clock;
    private final BridgeLogger log;
    private volatile Events events;
    private volatile SleepController sleepController = SleepController.UNSUPPORTED;

    private final Object cmdLock = new Object();
    private final AtomicInteger mcbState = new AtomicInteger(-1);
    private final AtomicInteger lastStatus = new AtomicInteger(-1);
    private final AtomicLong totalMessages = new AtomicLong(0);
    private final AtomicLong telemetrySeq = new AtomicLong(0);
    private final AtomicLong lastTelemetryElapsedMs = new AtomicLong(-1L);
    private final AtomicLong lastHeartbeatElapsedMs = new AtomicLong(-1L);
    private volatile String lastBindError = "";

    private final ConcurrentHashMap<String, Long> msgTypeCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> latestByType = new ConcurrentHashMap<>();

    // Live hardware state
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

    // Safety timers & disengage confirmation state
    private volatile long barTiltStartElapsedMs = -1L;
    private volatile long lastButtonPressElapsedMs = -BUTTON_DEBOUNCE_MS;
    private final AtomicBoolean watchdogDisengageInFlight = new AtomicBoolean(false);
    private final AtomicBoolean disengageInFlight = new AtomicBoolean(false);
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
    private volatile boolean pendingEngage = false;
    private final AtomicLong engageSeqAtSend = new AtomicLong(0L);
    private final AtomicLong disengageMinSeq = new AtomicLong(0L);
    private final AtomicInteger consecutiveRackedAfterSend = new AtomicInteger(0);

    public McbBridgeCore(Transport transport, Clock clock, Events events, BridgeLogger log) {
        this.transport = transport;
        this.clock = clock;
        this.events = events;
        this.log = log != null ? log : BridgeLogger.NOOP;
    }

    public void setEvents(Events events) {
        this.events = events;
    }

    public void setSleepController(SleepController sleepController) {
        this.sleepController = sleepController != null ? sleepController : SleepController.UNSUPPORTED;
    }

    public boolean isNativeSleepAvailable() {
        return sleepController.isNativeSleepAvailable();
    }

    /**
     * Puts the Tonal 2 display into real Android {@code SCREEN_OFF} so {@code MCBServiceElite}
     * spins down the fans, ONLY after confirming via fresh board telemetry that weight is OFF.
     *
     * @return {@code null} on success, or a human-readable refusal/error message.
     */
    public String requestNativeSleep() {
        SleepController sc = sleepController;
        if (!sc.isNativeSleepAvailable()) {
            return "Native sleep unavailable (SleepAdminReceiver device admin not active)";
        }
        if (!disableWeightConfirmed("HTTP_POWER_SLEEP")) {
            return "Cannot sleep: WEIGHT OFF not confirmed by board telemetry";
        }
        try {
            if (!sc.sleepNow()) {
                return "Failed to enter native sleep";
            }
            log.info("Entered native SCREEN_OFF sleep after telemetry-confirmed WEIGHT OFF");
            return null;
        } catch (Throwable t) {
            log.error("Native sleep threw: " + t, t);
            return "Native sleep error: " + t.getMessage();
        }
    }

    public void setMcbState(int state) {
        mcbState.set(state);
    }

    public void setLastStatus(int status) {
        lastStatus.set(status);
    }

    public void setLastBindError(String error) {
        lastBindError = error == null ? "" : error;
    }

    public void onTransportDisconnected() {
        boolean possiblyEngaged = isWeightPossiblyOn();
        motorState = "FAULT";
        if (possiblyEngaged) {
            weightEnabled = true;
        }
        log.warn("Disconnected from RiptMcbService -> FAULT (weightEnabled=" + weightEnabled + ")");
        Events ev = events;
        if (ev != null) {
            ev.onTelemetryUpdated(true);
            ev.onSafetyEvent(
                    "MCB_SERVICE_DISCONNECTED",
                    "bridge",
                    "Lost Binder connection to RiptMcbService; entered FAULT state"
            );
        }
    }

    public void updateHeartbeat() {
        lastHeartbeatElapsedMs.set(clock.elapsedRealtimeMs());
    }

    public boolean isTelemetryFresh() {
        long ts = lastTelemetryElapsedMs.get();
        if (ts < 0) return false;
        long age = clock.elapsedRealtimeMs() - ts;
        return age >= 0 && age <= TELEMETRY_STALE_MS;
    }

    /**
     * Enters shutdown atomically under {@code cmdLock}, making teardown mutually exclusive with
     * {@link #enableWeight()}, {@link #setTargetWeight}, and {@link #setAccessory}.
     *
     * @return {@code true} if weight may currently be engaged and requires a final WEIGHT OFF.
     */
    public boolean beginShutdown() {
        synchronized (cmdLock) {
            shuttingDown.set(true);
            return isWeightPossiblyOn();
        }
    }

    public boolean isEngaged() {
        return weightEnabled || !lastIsRacked || pendingEngage;
    }

    public boolean isWeightPossiblyOn() {
        if (isEngaged()) return true;
        if (!transport.isBound() || !isTelemetryFresh()) return true;
        return false;
    }

    public boolean isAccessoryPending() {
        return expectedAccessory != null && !expectedAccessory.equals(activeAccessory);
    }

    public boolean isButtonEngageHeld() {
        return offTonalStepHeld || stepLoadHold || isAccessoryPending();
    }

    public void runSafetyWatchdogTick() {
        try {
            long now = clock.elapsedRealtimeMs();
            boolean engaged = isEngaged();
            Events ev = events;

            // 1. Stale board telemetry, heartbeat timeout, or WS client loss while weight is engaged
            if (engaged) {
                if (!isTelemetryFresh()) {
                    triggerAsyncSafetyDisengage(
                            "TELEMETRY_STALE",
                            "Watchdog disengage: board telemetry stale while weight engaged"
                    );
                    return;
                }
                long hb = lastHeartbeatElapsedMs.get();
                boolean noClients = (ev == null || ev.activeClientCount() == 0);
                boolean hbExpired = (hb >= 0 && (now - hb) > HEARTBEAT_TIMEOUT_MS);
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
                    if (barTiltStartElapsedMs < 0) {
                        barTiltStartElapsedMs = now;
                    } else if ((now - barTiltStartElapsedMs) >= BAR_TILT_DWELL_MS) {
                        barTiltStartElapsedMs = -1L;
                        triggerAsyncSafetyDisengage(
                                "BAR_TILT_CUTOUT",
                                String.format(
                                        Locale.US,
                                        "Bar tilt cutout triggered (delta %.1f cm >= %.1f cm)",
                                        deltaCm,
                                        BAR_TILT_DELTA_CM
                                )
                        );
                    }
                } else {
                    barTiltStartElapsedMs = -1L;
                }
            } else {
                barTiltStartElapsedMs = -1L;
            }
        } catch (Throwable t) {
            log.error("Watchdog tick error: " + t, t);
        }
    }

    public void triggerAsyncSafetyDisengage(String reason, String message) {
        if (!watchdogDisengageInFlight.compareAndSet(false, true)) return;
        log.warn("Safety disengage triggered [" + reason + "]: " + message);
        Events ev = events;
        if (ev != null) {
            ev.scheduleAsyncSafetyDisengage(reason, message);
        } else {
            watchdogDisengageInFlight.set(false);
        }
    }

    /** Executes the scheduled async safety disengage body and clears the in-flight guard. */
    public void executeAsyncSafetyDisengage(String reason, String message) {
        try {
            boolean confirmed = disableWeightConfirmed(reason);
            Events ev = events;
            if (ev != null) {
                ev.onSafetyEvent(
                        confirmed ? reason : "DISENGAGE_NOT_CONFIRMED",
                        "watchdog",
                        confirmed ? message : (message + " (board did not confirm racked)")
                );
            }
        } finally {
            watchdogDisengageInFlight.set(false);
        }
    }

    // ---- Motor Commands (Synchronized under cmdLock) ----

    public boolean sendRackCommand(boolean rackOff) throws Exception {
        JSONObject body = new JSONObject();
        body.put("location", 0);
        body.put("rack_en", rackOff ? 1 : 0);
        JSONObject msg = new JSONObject();
        msg.put("msgtype", MSG_RACK);
        msg.put("body", body);
        String payload = msg.toString();
        log.info("TX RACK (" + (rackOff ? "WEIGHT OFF" : "WEIGHT ON") + "): " + payload);
        return transport.sendJson(payload);
    }

    /**
     * Unconditional WEIGHT OFF: sends RACK(rack_en=1) and waits for {@link #DISENGAGE_SETTLE_SAMPLES}
     * consecutive fresh {@code 0x1024} frames arriving after the command was sent confirming
     * {@code is_racked == true}.
     *
     * <p>If transmission fails, times out, or is interrupted, the bridge remains in {@code FAULT}
     * with {@code weightEnabled = true} — never reporting {@code IDLE_WEIGHT_OFF} without fresh
     * board confirmation.
     */
    public boolean disableWeightConfirmed(String reason) {
        synchronized (cmdLock) {
            long seqBefore = telemetrySeq.get();
            disengageMinSeq.set(seqBefore);
            consecutiveRackedAfterSend.set(0);
            disengageInFlight.set(true);
            try {
                boolean sent = false;
                try {
                    sent = sendRackCommand(true);
                } catch (Throwable t) {
                    log.error("WEIGHT OFF send failed (" + reason + "): " + t, t);
                }
                if (!sent) {
                    motorState = "FAULT";
                    weightEnabled = true;
                    notifyTelemetry(true);
                    return false;
                }

                long deadline = clock.elapsedRealtimeMs() + DISENGAGE_CONFIRM_TIMEOUT_MS;
                boolean interrupted = false;
                while (clock.elapsedRealtimeMs() < deadline) {
                    if (telemetrySeq.get() > seqBefore
                            && lastIsRacked
                            && consecutiveRackedAfterSend.get() >= DISENGAGE_SETTLE_SAMPLES) {
                        pendingEngage = false;
                        weightEnabled = false;
                        appliedWeightLb = 0.0;
                        motorBaseWeightLb = 0.0;
                        spottedWeightLb = 0.0;
                        if (!"FAULT".equals(motorState)
                                || "CLEAR_FAULT".equals(reason)
                                || "CUSTOM_MODE".equals(reason)) {
                            motorState = "IDLE_WEIGHT_OFF";
                        }
                        log.info("WEIGHT OFF confirmed by board telemetry (" + reason + ")");
                        notifyTelemetry(true);
                        return true;
                    }
                    try {
                        clock.sleepMs(20L);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        interrupted = true;
                        break;
                    }
                }

                log.error(
                        "WEIGHT OFF NOT confirmed (" + reason
                                + (interrupted ? ", interrupted" : ", timed out")
                                + ") -> FAULT",
                        null
                );
                motorState = "FAULT";
                weightEnabled = true;
                notifyTelemetry(true);
                return false;
            } finally {
                disengageInFlight.set(false);
            }
        }
    }

    public String enableWeight() {
        synchronized (cmdLock) {
            if (shuttingDown.get()) {
                return "Bridge is shutting down";
            }
            if (!transport.isBound() || !isTelemetryFresh()) {
                return "Motor board link unavailable or telemetry stale";
            }
            if ("FAULT".equals(motorState)) {
                return "Motor is in FAULT state — clear fault before engaging";
            }
            if (offTonalStepHeld) {
                return "Refused: off-Tonal step active";
            }
            try {
                String profErr = sendCurrentProfileLocked();
                if (profErr != null) return profErr;
                long seqBefore = telemetrySeq.get();
                boolean ok = sendRackCommand(false);
                if (!ok) return "MCBService rejected WEIGHT ON";
                // Conservatively treat weight as engaged until a fresh 0x1024 sample resolves it.
                engageSeqAtSend.set(seqBefore);
                pendingEngage = true;
                weightEnabled = true;
                motorState = "ENGAGED";
                updateHeartbeat();
                notifyTelemetry(true);
                return null;
            } catch (Throwable t) {
                log.error("enableWeight failed: " + t, t);
                return "enableWeight error: " + t.getMessage();
            }
        }
    }

    public String toggleWeight() {
        if (isEngaged()) {
            boolean confirmed = disableWeightConfirmed("TOGGLE_OFF");
            return confirmed ? null : "WEIGHT OFF sent but not confirmed by board";
        }
        return enableWeight();
    }

    public String setTargetWeight(double weightLb, String profile, int modPct, boolean requireDisengaged) {
        if (Double.isNaN(weightLb) || Double.isInfinite(weightLb)) {
            return "Weight must be finite";
        }
        double rounded = round1(weightLb);
        if (rounded < MIN_WEIGHT_LB || rounded > MAX_WEIGHT_LB) {
            return String.format(
                    Locale.US,
                    "Weight %.1f lb outside Tonal 2 range (%.1f-%.1f lb)",
                    rounded,
                    MIN_WEIGHT_LB,
                    MAX_WEIGHT_LB
            );
        }
        String normProfile = (profile == null || profile.trim().isEmpty())
                ? "standard"
                : profile.trim().toLowerCase(Locale.US);
        int clampedPct = Math.max(0, Math.min(100, modPct));

        synchronized (cmdLock) {
            if (shuttingDown.get()) {
                return "Bridge is shutting down";
            }
            if (requireDisengaged && isWeightPossiblyOn()) {
                return "Cannot change weight while weight is engaged or telemetry is stale";
            }
            if (isEngaged()) {
                return "Cannot mutate motor profile while weight is engaged";
            }
            if ("FAULT".equals(motorState)) {
                return "Cannot change weight while motor is in FAULT state";
            }
            if (!transport.isBound() || !isTelemetryFresh()) {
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
            notifyTelemetry(true);
            return null;
        }
    }

    public String setAccessory(String acc, boolean requireDisengaged) {
        if (acc == null || acc.trim().isEmpty()) return "Invalid accessory";
        String norm = acc.trim().toUpperCase(Locale.US);
        synchronized (cmdLock) {
            if (shuttingDown.get()) {
                return "Bridge is shutting down";
            }
            if (requireDisengaged && isWeightPossiblyOn()) {
                return "Cannot change accessory while weight is engaged or telemetry is stale";
            }
            if (isEngaged()) {
                return "Cannot change accessory while weight is engaged";
            }
            if ("FAULT".equals(motorState)) {
                return "Cannot change accessory while motor is in FAULT state";
            }
            if (!transport.isBound() || !isTelemetryFresh()) {
                return "Motor board link unavailable or telemetry stale";
            }
            activeAccessory = norm;
            notifyTelemetry(true);
            return null;
        }
    }

    public boolean clearFault() {
        return disableWeightConfirmed("CLEAR_FAULT");
    }

    public boolean ensureCustomMode() {
        return disableWeightConfirmed("CUSTOM_MODE");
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

            double extraLb = round1(targetWeightLb * modifierPct / 100.0);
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
            log.info("TX MASS_PROFILE_SET: " + payload);
            boolean ok = transport.sendJson(payload);
            return ok ? null : "MCBService rejected MASS_PROFILE_SET";
        } catch (Throwable t) {
            log.error("sendCurrentProfileLocked failed: " + t, t);
            return "Profile send failed: " + t.getMessage();
        }
    }

    // ---- Incoming MCB Telemetry ----

    public void handleMcbMessage(String jsonStr) {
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
                log.info("MCB[" + msgType + " (0x" + Integer.toHexString(msgCode) + ") #" + cnt + "]: " + jsonStr);
            }

            JSONObject body = obj.optJSONObject("body");
            if (body == null) body = obj;

            if (msgCode == MSG_MOTOR_SAMPLE) {
                Object rawRacked = body.opt("is_racked");
                if (!(rawRacked instanceof Boolean)) {
                    log.warn("Ignoring 0x1024 motor sample with missing or non-boolean is_racked");
                    return;
                }
                boolean isRacked = (Boolean) rawRacked;

                lastTelemetryElapsedMs.set(clock.elapsedRealtimeMs());
                long seq = telemetrySeq.incrementAndGet();

                if (pendingEngage && seq > engageSeqAtSend.get()) {
                    pendingEngage = false;
                }

                double applied = body.optDouble(
                        "total_weight_applied_lbs",
                        body.optDouble("base_weight_applied_lbs", 0.0)
                );
                double baseApplied = body.optDouble("base_weight_applied_lbs", 0.0);
                double spotted = body.optDouble("spotted_weight_applied_lbs", 0.0);

                lastIsRacked = isRacked;
                if (isRacked) {
                    if (seq > disengageMinSeq.get()) {
                        consecutiveRackedAfterSend.updateAndGet(v -> Math.min(v + 1, 100));
                    }
                } else {
                    consecutiveRackedAfterSend.set(0);
                }

                boolean engaged = !isRacked;
                boolean inFaultOrDisengage = disengageInFlight.get() || "FAULT".equals(motorState);
                if (engaged) {
                    // Fail-safe: never under-report engaged weight even in FAULT/disengage
                    weightEnabled = true;
                } else if (!inFaultOrDisengage) {
                    weightEnabled = false;
                }

                appliedWeightLb = engaged && !Double.isNaN(applied) ? applied : 0.0;
                motorBaseWeightLb = engaged && !Double.isNaN(baseApplied) ? baseApplied : 0.0;
                spottedWeightLb = engaged && !Double.isNaN(spotted) ? spotted : 0.0;

                if (!inFaultOrDisengage) {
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

                notifyTelemetry(false);

            } else if (msgCode == MSG_PROFILE_ECHO) {
                double echoBase = body.optDouble("base_weight_lbs", -1.0);
                int echoMode = body.optInt("control_mode", -1);
                if (!Double.isNaN(echoBase) && echoBase >= 0) {
                    echoedBaseWeightLb = echoBase;
                    echoedControlMode = echoMode;
                    profileEchoState = (Math.abs(echoBase - targetWeightLb) < 0.15) ? "confirmed" : "mismatch";
                }
                notifyTelemetry(true);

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
                notifyTelemetry(true);

            } else if (msgCode == MSG_COL_ROTATION) {
                // Live Tonal 2 capture confirmed left_position/right_position are already discrete notches (1..5)
                if (body.has("left_position")) rotLeft = clampInt(body.optInt("left_position", 2), 1, 5);
                if (body.has("right_position")) rotRight = clampInt(body.optInt("right_position", 2), 1, 5);
                if (body.has("left_unlocked")) rotLeftUnlocked = body.optBoolean("left_unlocked", false);
                if (body.has("right_unlocked")) rotRightUnlocked = body.optBoolean("right_unlocked", false);
                notifyTelemetry(true);

            } else if (msgCode == MSG_ARM_POSITION) {
                // Live Tonal 2 capture confirmed {"position": 1/2, "side": 0/1}
                int side = body.optInt("side", -1);
                int pos = body.optInt("position", -1);
                if (pos >= 0) {
                    if (side == 0) angleLeft = pos;
                    else if (side == 1) angleRight = pos;
                }
                notifyTelemetry(true);

            } else if (msgCode == MSG_BLE_BUTTON_V2) {
                int evCode = body.optInt("button_event", 0);
                if (evCode == 1) { // button press down
                    long now = clock.elapsedRealtimeMs();
                    if (now - lastButtonPressElapsedMs >= BUTTON_DEBOUNCE_MS) {
                        lastButtonPressElapsedMs = now;
                        boolean currentlyEngaged = isEngaged();
                        if (!currentlyEngaged && isButtonEngageHeld()) {
                            String reason = offTonalStepHeld ? "OFF_TONAL_STEP"
                                    : (stepLoadHold ? "STEP_LOAD_PENDING" : "ACCESSORY_PENDING");
                            triggerAsyncSafetyDisengage(reason, "Smart Handle press refused (" + reason + ")");
                            // Do NOT forward toggle_weight while held and disengaged
                            return;
                        }
                        Events ev = events;
                        if (ev != null) {
                            ev.onHandleEvent("toggle_weight", body);
                        }
                    }
                }
            }
        } catch (Throwable t) {
            log.warn("Failed parsing MCB JSON: " + t.getMessage());
        }
    }

    private void notifyTelemetry(boolean force) {
        Events ev = events;
        if (ev != null) {
            ev.onTelemetryUpdated(force);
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
            h.put("supports_native_sleep", isNativeSleepAvailable());
            h.put("mcb_bound", transport.isBound());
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
            t.put("link_lost", !transport.isBound() || !isTelemetryFresh());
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
            d.put("mcb_bound", transport.isBound());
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
            long lastMs = lastTelemetryElapsedMs.get();
            d.put("last_telemetry_age_ms", lastMs >= 0 ? (clock.elapsedRealtimeMs() - lastMs) : -1);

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

    public long currentEpochMillis() {
        return clock.epochMillis();
    }

    public static double round1(double v) {
        return Math.round(v * 10.0) / 10.0;
    }
}
