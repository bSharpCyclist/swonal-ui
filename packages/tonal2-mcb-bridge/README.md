# Swonal Tonal 2 MCB Bridge (`com.swonal.mcbbridge`)

Loopback-only (`127.0.0.1:8765`) Android foreground service that bridges Tonal 2's preinstalled `com.riptlabs.mcb.service/com.riptlabs.common.mcb.RiptMcbService` (`IRiptMcbService` Binder JSON IPC) to the `swonal-kiosk` WebSocket/REST daemon protocol.

## Why This Exists on Tonal 2

Unlike Tonal 1 (MediaTek MT8173 + `/dev/ttyACM0` USB CDC serial), Tonal 2 (Qualcomm QCS605, Android 10) connects to its Tahoe T3.0 Motor Control Board (`500-0131`) via `/dev/spidev1.0` + `/dev/gpiochip0` (`m2t_data_ready`) and to its on-board Nordic `nRF52833` Smart Handle BLE central (`500-1206`) via `/dev/ttyHS1` + `nrf52_reset`.

Binding directly to Tonal's running `RiptMcbService` provides:
- 50 Hz dual-cable telemetry (`0x1024`), arm height/rotation/angle sensors (`0x1020`/`0x1021`/`0x1025`), profile echo confirmation (`0x1023`), and Smart Handle/Bar BLE button events (`0x2003`) over plain JSON.
- 100% offline operation with zero Termux/Python dependencies and no custom SPI/GPIO driver.
- Non-destructive coexistence with Stock Tonal (no `MCBServiceElite` teardown needed; stock A/B fallback slot stays untouched).

## Hardware Safety Invariants

- **Loopback-only binding:** listens exclusively on `127.0.0.1:8765`.
- **Tonal 2 per-cable limits:** enforces `5.0–125.0 lb` per cable (including mode extra load) and refuses weight/mode/accessory mutations while weight is engaged or telemetry is stale (`> 1500 ms`).
- **Telemetry-confirmed `WEIGHT OFF`:** sends `RACK` (`msgtype: 4136`, `location: 0`, `rack_en: 1`) and requires 3 consecutive fresh `0x1024` frames confirming `is_racked == true` before leaving `FAULT` / reporting weight off.
- **Heartbeat & disconnect watchdog:** disengages automatically if WebSocket heartbeats lapse (`> 5 s`) or all WebSocket clients disconnect while engaged.
- **`BAR` tilt cutout:** disengages automatically if `|left - right| >= 35 cm` for `>= 250 ms` while `accessory == "BAR"` and engaged.

## Standalone Boot Persistence (Rooted Slot Only)

Copy `scripts/99-swonal-tonal2.sh` to `/data/adb/service.d/99-swonal-tonal2.sh` (`chmod 0755`) on a Magisk-rooted slot (e.g. slot `a`). Switching back to an unpatched stock slot (`b`) ignores `/data/adb/service.d/` completely and boots Stock Tonal normally.
