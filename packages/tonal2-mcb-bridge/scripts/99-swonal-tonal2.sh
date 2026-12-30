#!/system/bin/sh
# Swonal Tonal 2 standalone boot script (Magisk /data/adb/service.d/99-swonal-tonal2.sh)
# Runs ONLY when booted on a Magisk-rooted slot (e.g. slot a). Completely ignored on stock slot b.
TAG="swonal_tonal2_boot"

# 1. Wait for Android boot_completed (up to 90s)
i=0
while [ "$(getprop sys.boot_completed)" != "1" ] && [ "$i" -lt 90 ]; do
    sleep 1
    i=$((i + 1))
done
sleep 3

# 2. Wait for com.riptlabs.mcb.service (MCBServiceElite) to come up (up to 30s)
i=0
while ! pidof com.riptlabs.mcb.service >/dev/null 2>&1 && [ "$i" -lt 30 ]; do
    sleep 1
    i=$((i + 1))
done

# 3. Ensure Doze whitelist so sleep/wake never pauses the loopback bridge or kiosk
dumpsys deviceidle whitelist +com.swonal.mcbbridge >/dev/null 2>&1
dumpsys deviceidle whitelist +com.swonal.kiosk >/dev/null 2>&1

# 4. Start loopback-only Tonal 2 MCB Binder bridge (127.0.0.1:8765)
am start-foreground-service -n com.swonal.mcbbridge/.McbBridgeService >/dev/null 2>&1
log -p i -t "$TAG" "Started com.swonal.mcbbridge/.McbBridgeService"

# 5. Exit Tonal kiosk LockTask in memory (non-destructive) and launch Swonal Kiosk
attempt=0
while [ "$attempt" -lt 3 ]; do
    sleep 3
    am force-stop com.tonal.trainer >/dev/null 2>&1
    am force-stop com.tonal.tonallauncher >/dev/null 2>&1
    LOCK_STACK="$(dumpsys activity activities | awk '/mLockTaskModeTasks=/{f=1;next} f && /StackId=/{sub(/.*StackId=/,""); sub(/[^0-9].*/,""); print; exit}')"
    if [ -n "$LOCK_STACK" ]; then
        am stack remove "$LOCK_STACK" >/dev/null 2>&1
        log -p i -t "$TAG" "Cleared LockTask stack $LOCK_STACK"
    fi
    sleep 1
    if am start -n com.swonal.kiosk/.ui.MainActivity >/dev/null 2>&1; then
        log -p i -t "$TAG" "Launched com.swonal.kiosk/.ui.MainActivity (attempt $attempt)"
        break
    fi
    attempt=$((attempt + 1))
done
