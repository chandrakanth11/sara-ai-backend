# SARA AI V3 Phase 3 deployment

## Backend + Parent Portal

1. Download and extract `SARA_AI_V3_PHASE3_COMPLETE_BUILD.zip`.
2. Open the extracted `sara-ai-backend-main` folder.
3. Back up your current GitHub repository before replacing files.
4. Replace the matching repository files with this folder's files. Keep your Render environment variables; do not commit `.env` or secrets.
5. Commit and push to the same GitHub branch connected to your Render service.
6. Wait for Render to finish deploying.
7. Check `/health`, then sign in at `/parent`.
8. Select the linked wearable and open **AI Companion & Learning Controls**. Test the three switches and the two activity history panels.

New SQLite tables are created automatically on startup. Keep `SARA_DB_PATH` on persistent storage; otherwise Render restarts may erase routine and companion history.

## ESP32 firmware

1. Open `firmware/SARA_AI_V3_PHASE3.ino` in Arduino IDE.
2. Confirm the pin map against the physical wiring before uploading.
3. Enter Wi-Fi credentials, the same `DEVICE_AUTH_TOKEN` configured in Render, and any ThingSpeak values in the sketch. Do not push real credentials to GitHub.
4. Keep the existing library dependencies from your V2 sketch installed.
5. Select the same ESP32 board and port, compile, then upload.
6. Open Serial Monitor at 115200 baud.

## First tests

- Press START while online; say "Teach me maths".
- Say "Sara, I feel happy" to test the voluntary mood check-in.
- Say "Tell me a story" to test story mode.
- In the Parent Portal, verify learning and mood activity appear for the selected device.
- Test SOS separately; it must play `/MP3/0032.mp3` and must not depend on Gemini.
- Test DONE against an active scheduled routine; it must retain the exact routine/run completion behavior.

## Boundaries

This build adds local START-button MP3 shortcuts when the device is offline: 1 tap welcome, 2 taps water, 3 taps study, hold repeats the last track. These are not spoken-word recognition. Gemini chat, voice transcription, learning response generation and parent synchronization require network access. Parent-created schedule timing still runs on the backend; a complete offline cached timetable is not included yet.

The ESP32 source has not been compiled with your local Arduino toolchain or tested on your physical wearable in this environment. Treat the first upload as a controlled bench test, not as proof of child-safety readiness. Keep an adult-supervised backup and test the SOS path before real-world use.
