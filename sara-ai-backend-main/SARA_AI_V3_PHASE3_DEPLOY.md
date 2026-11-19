# SARA AI V3 Phase 3 deployment

## Backend + Parent Portal
1. Back up your current repo, then copy this folder over it (keep Render environment variables).
2. Required env: `DEVICE_AUTH_TOKEN`, `PARENT_DASHBOARD_TOKEN`, `GEMINI_API_KEY`, `SARA_TIMEZONE=Asia/Kolkata`, `SARA_DB_PATH` on persistent storage.
3. Push, wait for Render, check `/health` (version 4.3.0). New columns/tables migrate automatically.

## ESP32
1. Open `firmware/SARA_AI_V3_PHASE3/SARA_AI_V3_PHASE3.ino` in Arduino IDE.
2. Copy `secrets.h.example` to `secrets.h` in the same folder; fill Wi-Fi, host, token. Rotate any credentials that were ever in the old sketch.
3. **Voice hardware (new):** MAX98357A I2S amplifier + a small 4–8 Ω speaker. Wire VIN→5V, GND→GND, BCLK→GPIO16, LRC→GPIO17, DIN→GPIO23, SD and GAIN unconnected. Use a **second** speaker: the DFPlayer keeps its own speaker for reminders/SOS. Add a 470 µF capacitor across the amp's VIN/GND.
4. Other wiring: SOS GPIO27, DONE GPIO32, DFPlayer ESP RX=26 / TX=25 (TX through ~1 kΩ to DFPlayer RX), BUSY GPIO4, mic GPIO34, GPS 18/19, OLED 21/22. GPIO33 is unused. Power on/off is a hardware switch on the battery line.
5. Libraries: ArduinoJson 7, WebSockets, Adafruit SSD1306/GFX/ADS1X15/MPU6050/Unified Sensor, TinyGPSPlus, DFRobotDFPlayerMini, ThingSpeak.

## Check TTS before the device
Call `POST /api/v1/tts/test` (admin session) with a short sentence and play the WAV. If that fails, fix `GEMINI_API_KEY` / `SARA_TTS_MODEL` first; the device will otherwise fall back to MP3.

## Bench tests (in order)
0. Serial shows `I2S speaker ready`; Render logs show `(spoken replies)` on connect. Press DONE with no routine active, say "what is two plus two": Sara speaks, then listens for a follow-up.
1. Serial shows `Device authenticated by backend`; `/api/v1/status/ESP32_001` shows online.
2. Create a routine 2 min ahead: reminder plays, listening window opens after it ends, second play 5 min later, no third.
3. Press DONE: dashboard shows completed; press again: ignored.
4. Unplug Wi-Fi, wait for a cached routine: it plays locally; press DONE; reconnect: dashboard shows "done offline, synced later" once.
5. SOS online and offline (then reconnect): one alert per press, none lost.
6. Reboot mid-routine: no replay of audio; second play still happens on time.
7. OLED shows no GPS, sensors, IDs or Wi-Fi state.

The firmware (including the I2S voice path) was **not compiled or run on hardware** here; the streaming backend was tested with mocked Gemini calls. The backend changes were exercised with a local WebSocket test. Treat the first upload as a supervised bench test.
