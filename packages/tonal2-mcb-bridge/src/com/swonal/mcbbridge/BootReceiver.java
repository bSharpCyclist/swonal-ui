package com.swonal.mcbbridge;

import android.content.BroadcastReceiver;
import android.content.ComponentName;
import android.content.Context;
import android.content.Intent;
import android.os.Build;
import android.os.Handler;
import android.os.Looper;
import android.util.Log;

import java.io.BufferedReader;
import java.io.InputStreamReader;

/**
 * Slot-aware boot receiver: automatically starts McbBridgeService and launches Swonal Kiosk
 * ONLY on slot _a (custom Swonal slot). Complete no-op on stock slot _b.
 */
public class BootReceiver extends BroadcastReceiver {
    private static final String TAG = "SwonalMcbBridge";

    @Override
    public void onReceive(final Context context, Intent intent) {
        if (intent == null) return;
        String action = intent.getAction();
        if (!Intent.ACTION_BOOT_COMPLETED.equals(action)) return;

        String slot = readSlotSuffix();
        Log.i(TAG, "BOOT_COMPLETED received on slot_suffix=" + slot);
        if (!"_a".equals(slot)) {
            Log.i(TAG, "Not on slot _a (slot=" + slot + ") — leaving Stock Tonal untouched.");
            return;
        }

        // Start foreground MCB Binder bridge (127.0.0.1:8765) and ask it to launch Swonal Kiosk
        try {
            Intent svc = new Intent(context, McbBridgeService.class);
            svc.putExtra("launch_kiosk", true);
            if (Build.VERSION.SDK_INT >= 26) {
                context.startForegroundService(svc);
            } else {
                context.startService(svc);
            }
            Log.i(TAG, "Started McbBridgeService on boot (launch_kiosk=true)");
        } catch (Throwable t) {
            Log.e(TAG, "Failed starting McbBridgeService on boot: " + t, t);
        }
    }

    private static String readSlotSuffix() {
        try {
            Process p = Runtime.getRuntime().exec(new String[]{"getprop", "ro.boot.slot_suffix"});
            try (BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
                String line = br.readLine();
                return line == null ? "" : line.trim();
            }
        } catch (Throwable t) {
            return "";
        }
    }
}
