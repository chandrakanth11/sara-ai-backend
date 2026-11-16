# Sara AI — Render starter

A small FastAPI backend and browser dashboard for the Sara AI ESP32 wearable.

## Deploy to Render
1. Extract this ZIP on your PC.
2. Create a **private** GitHub repository named `sara-ai-backend`.
3. In PowerShell opened in this extracted folder, run:

```powershell
git init
git add .
git commit -m "Initial Sara AI backend"
git branch -M main
git remote add origin https://github.com/YOUR_GITHUB_USERNAME/sara-ai-backend.git
git push -u origin main
```

4. In Render choose **New + → Blueprint**, connect the repository, and apply the `render.yaml` blueprint.
5. After deployment, test `https://YOUR-SERVICE.onrender.com/health` and open `https://YOUR-SERVICE.onrender.com/`.
6. Optional: set `OPENAI_API_KEY` in Render → service → Environment. Without it, simple built-in fallback replies work.

## ESP32 WebSocket
Use `wss://YOUR-SERVICE.onrender.com/ws/voice/ESP32_001` (replace hostname with the one Render assigns).

## Important hardware limits
This starter accepts JSON events and text messages over WebSocket. It does **not** stream microphone audio or return live speech audio to the ESP32. MAX4466 is an analogue microphone/amplifier and DFPlayer Mini plays prerecorded MP3 files from its microSD card; it cannot play arbitrary live AI audio. With the listed hardware, use buttons/events + text responses and prerecorded DFPlayer prompts. Dynamic AI speech from the wearable needs a suitable audio streaming/playback design and additional compatible hardware.

SOS events are logged/acknowledged only; no SMS, phone call, or guardian notification is configured. This is not an emergency service. Free Render web services may sleep after inactivity, so first reconnect can take time.
