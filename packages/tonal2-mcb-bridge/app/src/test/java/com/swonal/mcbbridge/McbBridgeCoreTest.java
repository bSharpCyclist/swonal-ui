package com.swonal.mcbbridge;

import org.json.JSONObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class McbBridgeCoreTest {
    private FakeTransport transport;
    private FakeClock clock;
    private RecordingEvents events;
    private McbBridgeCore core;

    @BeforeEach
    void setUp() {
        transport = new FakeTransport();
        clock = new FakeClock(10_000L);
        events = new RecordingEvents();
        core = new McbBridgeCore(transport, clock, events, BridgeLogger.NOOP);
        // Seed one fresh racked telemetry sample so core starts with live board state
        sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0);
    }

    @Test
    void healthJsonAdvertisesTonal2LimitsAndCapabilities() throws Exception {
        JSONObject health = new JSONObject(core.buildHealthJson());
        assertEquals("ok", health.getString("status"));
        assertEquals("tonal2", health.getString("machine_model"));
        assertEquals(5.0, health.getDouble("minimum_resistance_lb"), 0.001);
        assertEquals(125.0, health.getDouble("maximum_resistance_lb"), 0.001);
        assertEquals(125.0, health.getDouble("model_max_per_cable_lb"), 0.001);
        assertTrue(health.getBoolean("weight_is_per_cable"));
        assertTrue(health.getBoolean("composite_modes"));
        assertTrue(health.getBoolean("load_acks"));
        assertTrue(health.getBoolean("mcb_bound"));
    }

    @Test
    void setTargetWeightEnforcesBoundsAndClampsModeExtraLoad() throws Exception {
        assertNotNull(core.setTargetWeight(4.9, "standard", 0, true));
        assertNotNull(core.setTargetWeight(125.1, "standard", 0, true));
        assertNotNull(core.setTargetWeight(Double.NaN, "standard", 0, true));
        assertNotNull(core.setTargetWeight(Double.POSITIVE_INFINITY, "standard", 0, true));
        assertTrue(transport.sent.isEmpty());

        // Composite chains+spotter near max per-cable load clamps extra load at 125.0 lb
        assertNull(core.setTargetWeight(120.0, "chains+spotter", 20, true));
        assertEquals(1, transport.sent.size());
        JSONObject msg = new JSONObject(transport.sent.get(0));
        assertEquals(McbBridgeCore.MSG_MASS_PROFILE_SET, msg.getInt("msgtype"));
        JSONObject body = msg.getJSONObject("body");
        assertEquals(120.0, body.getDouble("base_weight_lbs"), 0.001);
        assertEquals(5.0, body.getDouble("rom_weight_lbs"), 0.001);
        assertEquals(0, body.getInt("rom_weight_mode"));
        assertEquals(2, body.getInt("spotter_mode"));
        assertEquals(10, body.getInt("control_mode"));

        // Smart Flex + Burnout sets rom_weight_mode=4 and spotter_mode=1
        assertNull(core.setTargetWeight(40.0, "smart_flex+burnout", 25, true));
        JSONObject sfBody = new JSONObject(transport.sent.get(1)).getJSONObject("body");
        assertEquals(40.0, sfBody.getDouble("base_weight_lbs"), 0.001);
        assertEquals(10.0, sfBody.getDouble("rom_weight_lbs"), 0.001);
        assertEquals(4, sfBody.getInt("rom_weight_mode"));
        assertEquals(1, sfBody.getInt("spotter_mode"));

        // Eccentric sets ecc_weight_lbs and clamps at 125.0
        assertNull(core.setTargetWeight(122.0, "eccentric", 50, true));
        JSONObject eccBody = new JSONObject(transport.sent.get(2)).getJSONObject("body");
        assertEquals(3, eccBody.getInt("ecc_weight_lbs"));
    }

    @Test
    void setTargetWeightAndAccessoryRefusedWhileEngagedOrStale() {
        // Engaged state
        sendMotorSample(false, 25.0, 25.0, 0.0, 10.0, 10.0, 0.0, 0.0, 1);
        assertNotNull(core.setTargetWeight(30.0, "standard", 0, true));
        assertNotNull(core.setTargetWeight(30.0, "standard", 0, false));
        assertNotNull(core.setAccessory("BAR", true));
        assertNotNull(core.setAccessory("BAR", false));
        assertEquals(5.0, core.targetWeightLb, 0.001);
        assertEquals("HANDLES", core.activeAccessory);

        // Stale telemetry state
        sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1);
        clock.advance(McbBridgeCore.TELEMETRY_STALE_MS + 10);
        assertFalse(core.isTelemetryFresh());
        assertNotNull(core.setTargetWeight(30.0, "standard", 0, true));
        assertNotNull(core.setAccessory("BAR", true));
    }

    @Test
    void setTargetWeightRollsBackWhenTransportRejectsProfile() {
        transport.acceptSends.set(false);
        assertNotNull(core.setTargetWeight(50.0, "chains", 20, true));
        assertEquals(5.0, core.targetWeightLb, 0.001);
        assertEquals("standard", core.profileMode);
        assertEquals(0, core.modifierPct);
    }

    @Test
    void disableWeightRequiresThreeFreshPostCommandRackedFrames() {
        // Pre-seed 5 racked frames BEFORE disableWeightConfirmed is called — must NOT count!
        for (int i = 0; i < 5; i++) {
            sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0);
        }
        // Now engage
        sendMotorSample(false, 30.0, 30.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        assertTrue(core.weightEnabled);

        // Only deliver 2 racked frames after RACK is sent -> must fail confirmation and enter FAULT
        AtomicInteger delivered = new AtomicInteger(0);
        clock.onSleep = () -> {
            if (delivered.getAndIncrement() < 2) {
                sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0);
            }
            clock.advance(200L);
        };

        assertFalse(core.disableWeightConfirmed("WS_DISABLE"));
        assertEquals("FAULT", core.motorState);
        assertTrue(core.weightEnabled, "Must remain weightEnabled=true when disengage is unconfirmed");

        // A single spurious racked frame while in FAULT must NOT clear FAULT or weightEnabled
        sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0);
        assertEquals("FAULT", core.motorState);
        assertTrue(core.weightEnabled);
        assertNotNull(core.enableWeight(), "Must refuse engaging while in FAULT");

        // clearFault() receiving 3 consecutive fresh racked frames clears FAULT and weightEnabled
        AtomicInteger clearFrames = new AtomicInteger(0);
        clock.onSleep = () -> {
            if (clearFrames.getAndIncrement() < 3) {
                sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0);
            }
            clock.advance(20L);
        };

        assertTrue(core.clearFault());
        assertEquals("IDLE_WEIGHT_OFF", core.motorState);
        assertFalse(core.weightEnabled);
    }

    @Test
    void disableWeightStaysFaultWithWeightEnabledOnTransportFailure() {
        sendMotorSample(false, 35.0, 35.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        transport.acceptSends.set(false);

        assertFalse(core.disableWeightConfirmed("EMERGENCY"));
        assertEquals("FAULT", core.motorState);
        assertTrue(core.weightEnabled);
    }

    @Test
    void transportDisconnectEntersFaultAndEmitsSafetyEvent() {
        sendMotorSample(false, 40.0, 40.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        transport.bound.set(false);

        core.onTransportDisconnected();
        assertEquals("FAULT", core.motorState);
        assertTrue(core.weightEnabled);
        assertTrue(events.safetyReasons.contains("MCB_SERVICE_DISCONNECTED"));
    }

    @Test
    void watchdogDisengagesOnClientLossAndHeartbeatTimeout() {
        sendMotorSample(false, 30.0, 30.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        core.updateHeartbeat();

        // No WS clients connected -> triggers WS_CLIENT_LOST
        events.clientCount = 0;
        core.runSafetyWatchdogTick();
        assertEquals(List.of("WS_CLIENT_LOST"), events.scheduledDisengageReasons);

        // Reset async flag by executing with 3 racked frames
        AtomicInteger racks = new AtomicInteger(0);
        clock.onSleep = () -> {
            if (racks.getAndIncrement() < 3) {
                sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0);
            }
            clock.advance(20L);
        };
        core.executeAsyncSafetyDisengage("WS_CLIENT_LOST", "test");

        // Re-engage with 1 client and expire heartbeat past 5000 ms while keeping board telemetry fresh
        events.scheduledDisengageReasons.clear();
        events.clientCount = 1;
        sendMotorSample(false, 30.0, 30.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        core.updateHeartbeat();
        clock.advance(McbBridgeCore.HEARTBEAT_TIMEOUT_MS - 100);
        sendMotorSample(false, 30.0, 30.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        core.runSafetyWatchdogTick();
        assertTrue(events.scheduledDisengageReasons.isEmpty());

        clock.advance(200);
        sendMotorSample(false, 30.0, 30.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        core.runSafetyWatchdogTick();
        assertEquals(List.of("HEARTBEAT_TIMEOUT"), events.scheduledDisengageReasons);
    }

    @Test
    void barTiltCutoutRequiresBarAccessoryAnd250msDwell() {
        events.clientCount = 1;
        core.updateHeartbeat();

        // Handles accessory should NEVER trigger BAR tilt cutout
        sendMotorSample(false, 40.0, 40.0, 0.0, 20.0, 0.0, 0.0, 0.0, 0); // 50.8 cm delta
        core.runSafetyWatchdogTick();
        clock.advance(500);
        core.updateHeartbeat();
        core.runSafetyWatchdogTick();
        assertTrue(events.scheduledDisengageReasons.isEmpty());

        // Switch to BAR while disengaged, then engage with >= 35 cm delta
        sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0);
        assertNull(core.setAccessory("BAR", true));
        sendMotorSample(false, 40.0, 40.0, 0.0, 20.0, 0.0, 0.0, 0.0, 0); // 50.8 cm delta
        core.updateHeartbeat();

        core.runSafetyWatchdogTick(); // starts dwell timer
        clock.advance(200);
        core.runSafetyWatchdogTick(); // 200 ms < 250 ms
        assertTrue(events.scheduledDisengageReasons.isEmpty());

        // Drop below threshold -> resets dwell timer
        sendMotorSample(false, 40.0, 40.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        core.runSafetyWatchdogTick();
        sendMotorSample(false, 40.0, 40.0, 0.0, 20.0, 0.0, 0.0, 0.0, 0);
        core.runSafetyWatchdogTick(); // restarts dwell
        clock.advance(250);
        core.runSafetyWatchdogTick(); // 250 ms reached -> cutout!
        assertEquals(List.of("BAR_TILT_CUTOUT"), events.scheduledDisengageReasons);
    }

    @Test
    void smartHandleButtonRespectsHoldsWhenOffButNeverBlocksWeightOff() {
        // Active hold blocks handle engage while weight is OFF
        core.stepLoadHold = true;
        sendHandleButtonPress();
        assertTrue(events.handleActions.isEmpty(), "Held button press must not forward toggle_weight");
        assertEquals(List.of("STEP_LOAD_PENDING"), events.scheduledDisengageReasons);

        // Advance past debounce and engage weight: handle press MUST forward toggle_weight even while held
        clock.advance(McbBridgeCore.BUTTON_DEBOUNCE_MS + 50);
        sendMotorSample(false, 25.0, 25.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        sendHandleButtonPress();
        assertEquals(List.of("toggle_weight"), events.handleActions);

        // Rapid duplicate press within 400 ms is debounced
        clock.advance(100);
        sendHandleButtonPress();
        assertEquals(1, events.handleActions.size());
    }

    @Test
    void telemetryTranslationConvertsUnitsClampsArmsAndTracksProfileEcho() throws Exception {
        assertNull(core.setTargetWeight(25.0, "standard", 0, true));

        sendMotorSample(false, 27.5, 25.0, -2.5, 10.0, 5.0, 4.0, -2.0, 7);
        core.handleMcbMessage("{\"msgtype\":4131,\"body\":{\"base_weight_lbs\":25.0,\"control_mode\":10}}");
        core.handleMcbMessage("{\"msgtype\":4128,\"body\":{\"left_cart_position\":99,\"right_cart_position\":0}}");
        core.handleMcbMessage("{\"msgtype\":4129,\"body\":{\"left_position\":5,\"right_position\":1,\"left_unlocked\":true,\"right_unlocked\":false}}");
        core.handleMcbMessage("{\"msgtype\":4133,\"body\":{\"side\":0,\"position\":2}}");
        core.handleMcbMessage("{\"msgtype\":4133,\"body\":{\"side\":1,\"position\":1}}");

        JSONObject t = new JSONObject(core.buildTelemetryJson());
        assertTrue(t.getBoolean("weight_enabled"));
        assertEquals(27.5, t.getDouble("applied_resistance_lb"), 0.01);
        assertEquals(25.0, t.getDouble("motor_base_weight_lb"), 0.01);
        assertEquals(-2.5, t.getDouble("spotted_weight_lb"), 0.01);
        assertEquals(7, t.getInt("rep_count"));
        assertEquals(25.4, t.getJSONObject("left_cable").getDouble("position"), 0.05);
        assertEquals(12.7, t.getJSONObject("right_cable").getDouble("position"), 0.05);
        assertEquals(10.2, t.getJSONObject("left_cable").getDouble("velocity"), 0.1);
        assertEquals(14, t.getJSONObject("arm_positions").getJSONObject("height").getInt("left"));
        assertEquals(1, t.getJSONObject("arm_positions").getJSONObject("height").getInt("right"));
        assertTrue(t.getJSONObject("arm_positions").getJSONObject("rotation").getBoolean("left_unlocked"));
        assertEquals(2, t.getJSONObject("arm_positions").getJSONObject("angle").getInt("left"));
        assertEquals("confirmed", core.profileEchoState);
    }

    @Test
    void nativeSleepRequiresActiveAdminAndConfirmedWeightOff() throws Exception {
        // Default SleepController.UNSUPPORTED -> unavailable
        assertFalse(core.isNativeSleepAvailable());
        assertFalse(new JSONObject(core.buildHealthJson()).getBoolean("supports_native_sleep"));
        assertNotNull(core.requestNativeSleep());

        AtomicBoolean adminActive = new AtomicBoolean(true);
        AtomicInteger sleepCalls = new AtomicInteger(0);
        core.setSleepController(new McbBridgeCore.SleepController() {
            @Override
            public boolean isNativeSleepAvailable() {
                return adminActive.get();
            }

            @Override
            public boolean sleepNow() {
                sleepCalls.incrementAndGet();
                return true;
            }
        });
        assertTrue(core.isNativeSleepAvailable());
        assertTrue(new JSONObject(core.buildHealthJson()).getBoolean("supports_native_sleep"));

        // Engage weight and fail to confirm WEIGHT OFF -> MUST refuse sleep and never call sleepNow()
        sendMotorSample(false, 25.0, 25.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        clock.onSleep = () -> clock.advance(250L);
        assertNotNull(core.requestNativeSleep());
        assertEquals(0, sleepCalls.get(), "Must never sleep when WEIGHT OFF is not confirmed");
        assertEquals("FAULT", core.motorState);
        assertTrue(core.weightEnabled);

        // Once 3 fresh post-command racked frames confirm WEIGHT OFF -> sleepNow() runs once
        AtomicInteger racks = new AtomicInteger(0);
        clock.onSleep = () -> {
            if (racks.getAndIncrement() < 3) {
                sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0);
            }
            clock.advance(20L);
        };
        assertNull(core.requestNativeSleep());
        assertEquals(1, sleepCalls.get());
        assertFalse(core.weightEnabled);
    }

    @Test
    void watchdogDisengagesWhenTelemetryBecomesStaleWhileEngaged() {
        events.clientCount = 1;
        sendMotorSample(false, 35.0, 35.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        core.updateHeartbeat();

        // Advance past TELEMETRY_STALE_MS while keeping WS heartbeat fresh
        clock.advance(McbBridgeCore.TELEMETRY_STALE_MS + 100);
        core.updateHeartbeat();
        core.runSafetyWatchdogTick();

        assertEquals(List.of("TELEMETRY_STALE"), events.scheduledDisengageReasons);
    }

    @Test
    void acceptedEngageMarksPendingEngageUntilFreshSampleResolves() throws Exception {
        assertNull(core.setTargetWeight(30.0, "standard", 0, true));
        assertNull(core.enableWeight());

        // Immediately after WEIGHT ON succeeds (before next 0x1024), weight is treated as engaged
        assertTrue(core.isEngaged());
        assertTrue(core.weightEnabled);
        assertNotNull(core.setTargetWeight(40.0, "standard", 0, false));
        assertNotNull(core.setAccessory("BAR", false));

        // Second toggleWeight() must send WEIGHT OFF (rack_en=1), not WEIGHT ON again
        AtomicInteger racks = new AtomicInteger(0);
        clock.onSleep = () -> {
            if (racks.getAndIncrement() < 3) {
                sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0);
            }
            clock.advance(20L);
        };
        assertNull(core.toggleWeight());
        JSONObject lastSent = new JSONObject(transport.sent.get(transport.sent.size() - 1));
        assertEquals(McbBridgeCore.MSG_RACK, lastSent.getInt("msgtype"));
        assertEquals(1, lastSent.getJSONObject("body").getInt("rack_en"));
        assertFalse(core.isEngaged());
    }

    @Test
    void setAccessoryRefusedUnconditionallyWhenStaleUnboundOrFault() {
        // Stale telemetry -> refused even when requireDisengaged=false
        clock.advance(McbBridgeCore.TELEMETRY_STALE_MS + 50);
        assertNotNull(core.setAccessory("BAR", false));
        assertEquals("HANDLES", core.activeAccessory);

        // Fresh telemetry + FAULT -> refused even when requireDisengaged=false
        sendMotorSample(true, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0);
        core.motorState = "FAULT";
        assertNotNull(core.setAccessory("BAR", false));
        assertEquals("HANDLES", core.activeAccessory);

        // Fresh telemetry + IDLE + unbound -> refused
        core.motorState = "IDLE_WEIGHT_OFF";
        transport.bound.set(false);
        assertNotNull(core.setAccessory("BAR", false));
        assertEquals("HANDLES", core.activeAccessory);
    }

    @Test
    void missingOrNonBooleanIsRackedNeverAdvancesFreshnessOrConfirmsWeightOff() {
        // Engage weight, then deliver malformed 0x1024 frames missing is_racked or with string "true"
        sendMotorSample(false, 25.0, 25.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        clock.onSleep = () -> {
            core.handleMcbMessage("{\"msgtype\":4132,\"body\":{}}");
            core.handleMcbMessage("{\"msgtype\":4132,\"body\":{\"is_racked\":\"true\"}}");
            clock.advance(300L);
        };

        assertFalse(core.disableWeightConfirmed("WS_DISABLE"));
        assertEquals("FAULT", core.motorState);
        assertTrue(core.weightEnabled);
        clock.advance(10L);
        assertFalse(core.isTelemetryFresh(), "Malformed frames must not refresh telemetry timestamp");
    }

    @Test
    void beginShutdownPreventsSubsequentEngageAndMutation() {
        sendMotorSample(false, 25.0, 25.0, 0.0, 5.0, 5.0, 0.0, 0.0, 0);
        assertTrue(core.beginShutdown());
        assertNotNull(core.enableWeight());
        assertNotNull(core.setTargetWeight(20.0, "standard", 0, false));
        assertNotNull(core.setAccessory("BAR", false));
    }

    @Test
    void bootReceiverSlotMatchingOnlyStartsOnExactConfiguredSlot() {
        assertTrue(BootReceiver.shouldStartForSlot("_a", "_a"));
        assertTrue(BootReceiver.shouldStartForSlot("_b", "_b"));
        assertFalse(BootReceiver.shouldStartForSlot("_b", "_a"));
        assertFalse(BootReceiver.shouldStartForSlot("_a", "_b"));
        assertFalse(BootReceiver.shouldStartForSlot("", "_a"));
        assertFalse(BootReceiver.shouldStartForSlot(null, "_a"));
        assertFalse(BootReceiver.shouldStartForSlot("_a", "_c"));
    }

    private void sendMotorSample(
            boolean isRacked,
            double totalApplied,
            double baseApplied,
            double spotted,
            double posLIn,
            double posRIn,
            double velLIps,
            double velRIps,
            int reps
    ) {
        String json = "{"
                + "\"msgtype\":" + McbBridgeCore.MSG_MOTOR_SAMPLE + ","
                + "\"body\":{"
                + "\"is_racked\":" + isRacked + ","
                + "\"total_weight_applied_lbs\":" + totalApplied + ","
                + "\"base_weight_applied_lbs\":" + baseApplied + ","
                + "\"spotted_weight_applied_lbs\":" + spotted + ","
                + "\"position_cable_left_in\":" + posLIn + ","
                + "\"position_cable_right_in\":" + posRIn + ","
                + "\"speed_cable_left_ips\":" + velLIps + ","
                + "\"speed_cable_right_ips\":" + velRIps + ","
                + "\"rep_count\":" + reps
                + "}}";
        core.handleMcbMessage(json);
    }

    private void sendHandleButtonPress() {
        core.handleMcbMessage("{\"msgtype\":" + McbBridgeCore.MSG_BLE_BUTTON_V2 + ",\"body\":{\"button_event\":1}}");
    }

    private static class FakeTransport implements McbBridgeCore.Transport {
        final AtomicBoolean bound = new AtomicBoolean(true);
        final AtomicBoolean acceptSends = new AtomicBoolean(true);
        final List<String> sent = new CopyOnWriteArrayList<>();

        @Override
        public boolean isBound() {
            return bound.get();
        }

        @Override
        public boolean sendJson(String jsonPayload) {
            if (!acceptSends.get()) return false;
            sent.add(jsonPayload);
            return true;
        }
    }

    private static class FakeClock implements McbBridgeCore.Clock {
        private final AtomicLong elapsed;
        Runnable onSleep;

        FakeClock(long initialElapsedMs) {
            this.elapsed = new AtomicLong(initialElapsedMs);
        }

        void advance(long ms) {
            elapsed.addAndGet(ms);
        }

        @Override
        public long elapsedRealtimeMs() {
            return elapsed.get();
        }

        @Override
        public long epochMillis() {
            return 1_700_000_000_000L + elapsed.get();
        }

        @Override
        public void sleepMs(long ms) {
            if (onSleep != null) {
                onSleep.run();
            } else {
                elapsed.addAndGet(ms);
            }
        }
    }

    private static class RecordingEvents implements McbBridgeCore.Events {
        volatile int clientCount = 1;
        final List<String> handleActions = new ArrayList<>();
        final List<String> safetyReasons = new ArrayList<>();
        final List<String> scheduledDisengageReasons = new ArrayList<>();

        @Override
        public void onTelemetryUpdated(boolean force) {}

        @Override
        public void onHandleEvent(String action, JSONObject body) {
            handleActions.add(action);
        }

        @Override
        public void onSafetyEvent(String reason, String source, String message) {
            safetyReasons.add(reason);
        }

        @Override
        public int activeClientCount() {
            return clientCount;
        }

        @Override
        public void scheduleAsyncSafetyDisengage(String reason, String message) {
            scheduledDisengageReasons.add(reason);
        }
    }
}
