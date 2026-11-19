# SARA AI V3 Phase 3 deployment

## Backend + Parent Portal
1. Back up your current repo, then copy this folder over it (keep Render environment variables).
2. Required env: `DEVICE_AUTH_TOKEN`, `PARENT_DASHBOARD_TOKEN`, `GEMINI_API_KEY`, `SARA_TIMEZONE=Asia/Kolkata`, `SARA_DB_PATH` on persistent storage.
3. Push, wait for Render, check `/health` (version 4.3.0). New columns/tables migrate automatically.

## ESP32
1. Open `firmware/SARA_AI_V3_PHASE3/SARA_AI_V3_PHASE3.ino` in Arduino IDE.
2. Copy `secrets.h.example` to `secrets.h` in the same folder; fill Wi-Fi, host, token. Rotate any credentials that were ever in the old sketch.
3. Wiring: SOS GPIO27, DONE GPIO32, DFPlayer ESP RX=26 / TX=25 (TX through ~1 kΩ to DFPlayer RX), BUSY GPIO4, mic GPIO34, GPS 18/19, OLED 21/22. GPIO33 is unused. Power on/off is a hardware switch on the battery line.
4. Libraries: ArduinoJson 7, WebSockets, Adafruit SSD1306/GFX/ADS1X15/MPU6050/Unified Sensor, TinyGPSPlus, DFRobotDFPlayerMini, ThingSpeak.

## Bench tests (in order)
1. Serial shows `Device authenticated by backend`; `/api/v1/status/ESP32_001` shows online.
2. Create a routine 2 min ahead: reminder plays, listening window opens after it ends, second play 5 min later, no third.
3. Press DONE: dashboard shows completed; press again: ignored.
4. Unplug Wi-Fi, wait for a cached routine: it plays locally; press DONE; reconnect: dashboard shows "done offline, synced later" once.
5. SOS online and offline (then reconnect): one alert per press, none lost.
6. Reboot mid-routine: no replay of audio; second play still happens on time.
7. OLED shows no GPS, sensors, IDs or Wi-Fi state.

The firmware was **not compiled or run on hardware** here. The backend changes were exercised with a local WebSocket test. Treat the first upload as a supervised bench test.
