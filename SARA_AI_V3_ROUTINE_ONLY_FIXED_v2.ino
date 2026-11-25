/*
  SARA AI V3 - ROUTINE-ONLY AUDIO FIRMWARE (FIXED)
  Board: ESP32 Dev Module | Device: ESP32_001

  IMPORTANT PIN FIX:
    GPS UART1:      ESP32 RX16 <- GPS TX, ESP32 TX17 -> GPS RX
    DFPlayer UART2: ESP32 RX26 <- DFPlayer TX, ESP32 TX25 -> 1k -> DFPlayer RX
  GPS and DFPlayer MUST NOT share UART pins.

  BUTTONS (exactly three): START=GPIO33, SOS=GPIO27, DONE=GPIO32.
  Each button connects its GPIO to GND; INPUT_PULLUP is enabled.

  AUDIO RULES:
    - No startup welcome audio.
    - DFPlayer is silent except for a new scheduled routine occurrence.
    - A routine occurrence is played once; duplicate run IDs are ignored.
    - Generic backend and ThingSpeak audio commands are blocked.
    - START uploads microphone audio only; no offline MP3 shortcuts.
    - SOS sends an alert event only; no audio.
    - DONE reports completion only for an active routine; no audio.

  GPS/sensors are sent to the authenticated backend WebSocket.
  OLED displays Sara status/reply and battery percentage placeholder only.
  Time zone: IST.

  SECURITY: Replace all placeholders below. Rotate any Wi-Fi/API/device
  credentials previously pasted into chat or committed to a repository.
*/

#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <ThingSpeak.h>
#include <WebSocketsClient.h>
#include <ArduinoJson.h>
#include <Wire.h>
#include <time.h>
#include <Preferences.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
#include <Adafruit_ADS1X15.h>
#include <Adafruit_MPU6050.h>
#include <Adafruit_Sensor.h>
#include <TinyGPSPlus.h>
#include <DFRobotDFPlayerMini.h>

// ===================== USER SETTINGS =====================
const char* WIFI_SSID = "YOUR_WIFI_NAME";
const char* WIFI_PASSWORD = "YOUR_WIFI_PASSWORD";
const char* RENDER_HOST = "sara-ai-backend-p5mb.onrender.com";
const uint16_t RENDER_PORT = 443;
const char* DEVICE_ID = "ESP32_001";
const char* DEVICE_AUTH_TOKEN = "PASTE_ROTATED_DEVICE_AUTH_TOKEN_HERE";
const char* RENDER_WS_PATH = "/ws/voice/ESP32_001";

// Set channel ID to 0 to disable ThingSpeak. Keep keys private.
const unsigned long TS_TELEMETRY_CHANNEL_ID = 0;
const char* TS_WRITE_API_KEY = "YOUR_THINGSPEAK_WRITE_KEY";
const unsigned long TS_COMMAND_CHANNEL_ID = 0;
const char* TS_READ_API_KEY = "YOUR_THINGSPEAK_READ_KEY";

// ===================== PIN MAP =====================
const int SDA_PIN = 21;
const int SCL_PIN = 22;

// GPS: retain the working GPS connection on GPIO16/17.
const int GPS_RX = 16; // ESP32 RX <- GPS TX
const int GPS_TX = 17; // ESP32 TX -> GPS RX (optional)

// DFPlayer uses a DIFFERENT UART pair.
const int DF_RX = 26;  // ESP32 RX <- DFPlayer TX
const int DF_TX = 25;  // ESP32 TX -> 1k resistor -> DFPlayer RX
const int DF_BUSY = 4;

const int MIC_PIN = 34; // MAX4466 OUT -> GPIO34
const int START_PIN = 33;
const int SOS_PIN = 27;
const int DONE_PIN = 32;
const int LED_PIN = 2;

// ===================== TIMING / AUDIO =====================
const uint32_t SAMPLE_RATE = 8000;
const uint32_t RECORD_SECONDS = 3;
const size_t SAMPLE_COUNT = SAMPLE_RATE * RECORD_SECONDS;
const size_t PCM_BYTES = SAMPLE_COUNT * sizeof(int16_t);
const uint32_t SAMPLE_PERIOD_US = 1000000UL / SAMPLE_RATE;

const unsigned long SENSOR_MS = 250;
const unsigned long TELEMETRY_MS = 20000;
const unsigned long COMMAND_MS = 20000;
const unsigned long GPS_UPLOAD_MS = 5000; // Faster live map refresh (backend accepts sensor frames).
const unsigned long WIFI_RETRY_MS = 10000;
const unsigned long CLOCK_RETRY_MS = 60000;

// ===================== HARDWARE OBJECTS =====================
Adafruit_SSD1306 oled(128, 64, &Wire, -1);
Adafruit_ADS1115 ads;
Adafruit_MPU6050 mpu;
TinyGPSPlus gps;
HardwareSerial gpsSerial(1);
HardwareSerial dfSerial(2);
DFRobotDFPlayerMini player;
WiFiClientSecure tsClient;
WebSocketsClient ws;
Preferences saraPrefs;

// ===================== STATE =====================
bool oledOK = false, adsOK = false, mpuOK = false, playerOK = false;
bool wsStarted = false, wsAuthenticated = false;
bool clockOK = false, recording = false;

float ax = 0, ay = 0, az = 0;
float gx = 0, gy = 0, gz = 0, tempC = 0;
int16_t adsA0 = 0;
int micPeakToPeak = 0;

bool gpsFix = false;
double latitude = 0, longitude = 0;
uint32_t satellites = 0;

unsigned long lastSensor = 0, lastTelemetry = 0, lastCommand = 0;
unsigned long lastWiFi = 0, lastClock = 0, lastGPSUpload = 0;
String lastCommandText = "";
String lastReply = "Sara AI ready";

int32_t activeRoutineId = 0;
String activeRoutineTitle = "";
String activeRoutineRunId = "";
String lastPlayedRoutineRunId = "";
bool routineCompletionPending = false;
bool routineDoneRequested = false;

bool pendingSOS = false;
String pendingSOSAlertId = "";
uint16_t lastPlayedTrack = 0;

String oledLine1 = "Sara AI ready";
String oledLine2 = "";
int batteryPercent = -1; // No battery ADC divider is defined in this build.

int16_t pcm[SAMPLE_COUNT];

// ===================== OLED =====================
void renderDisplay() {
  if (!oledOK) return;
  oled.clearDisplay();
  oled.setTextSize(1);
  oled.setTextColor(SSD1306_WHITE);
  oled.setCursor(0, 0);
  oled.println("SARA AI");
  oled.print("Battery: ");
  if (batteryPercent >= 0) {
    oled.print(batteryPercent);
    oled.println("%");
  } else {
    oled.println("--%");
  }
  oled.println("----------------");
  oled.println(oledLine1);
  if (oledLine2.length()) oled.println(oledLine2);
  oled.display();
}

void showMsg(const String& a, const String& b = "") {
  oledLine1 = a;
  oledLine2 = b;
  renderDisplay();
}

// ===================== ROUTINE-ONLY DFPLAYER =====================
// This is the ONLY function in this firmware that starts MP3 playback.
void playRoutineTrack(uint16_t trackNumber) {
  if (!playerOK) {
    Serial.println("DFPlayer unavailable; routine audio skipped");
    return;
  }
  if (activeRoutineId <= 0 || activeRoutineRunId.length() == 0) {
    Serial.println("DFPlayer BLOCKED: no active routine occurrence");
    return;
  }
  if (trackNumber < 1 || trackNumber > 99) {
    Serial.println("DFPlayer BLOCKED: invalid routine track");
    return;
  }
  player.stop();
  delay(120);
  player.disableLoopAll();
  player.disableLoop();
  delay(80);
  player.playMp3Folder(trackNumber);
  lastPlayedTrack = trackNumber;
  Serial.printf("ROUTINE AUDIO: /MP3/%04u.mp3\n", trackNumber);
}

// ===================== SMALL HELPERS =====================
String makeAlertId() {
  return String(DEVICE_ID) + "-" + String((uint32_t)esp_random(), HEX);
}

bool socketReady() {
  return WiFi.status() == WL_CONNECTED && wsStarted && wsAuthenticated;
}

// ===================== SOS EVENT =====================
void persistPendingSOS() {
  pendingSOS = true;
  if (pendingSOSAlertId.length() == 0) pendingSOSAlertId = makeAlertId();
  saraPrefs.putBool("pendingSOS", true);
  saraPrefs.putString("pendingSOSId", pendingSOSAlertId);
}

void sendEvent(const char* eventName, const char* message = "") {
  const bool isSOS = (strcmp(eventName, "sos") == 0);
  if (isSOS) persistPendingSOS();

  if (!socketReady()) {
    Serial.printf("Event queued (WebSocket not authenticated): %s\n", eventName);
    return;
  }

  JsonDocument d;
  d["type"] = "device_event";
  d["device_id"] = DEVICE_ID;
  d["event"] = eventName;
  if (message && message[0]) d["message"] = message;

  if (isSOS) {
    d["alert_id"] = pendingSOSAlertId;
  }

  d["gps_fix"] = gpsFix;
  d["satellites"] = satellites;
  if (gpsFix) {
    d["latitude"] = latitude;
    d["longitude"] = longitude;
    d["gps_age_ms"] = gps.location.age();
  } else if (gps.location.isValid()) {
    d["gps_age_ms"] = gps.location.age();
  }

  String out;
  serializeJson(d, out);
  bool ok = ws.sendTXT(out);
  Serial.printf("Event %s: %s\n", eventName, ok ? "queued to socket" : "socket send failed");
  if (!ok && isSOS) persistPendingSOS();
}

void sendPendingSOS() {
  if (!pendingSOS || !socketReady()) return;
  Serial.println("Retrying pending SOS after backend authentication");
  // Reuse the same alert_id so a retry cannot create duplicate parent alerts.
  sendEvent("sos", "SOS button pressed; retry after connection restored");
}

// ===================== SENSOR / GPS UPLOAD =====================
void sendSensorUpdate() {
  if (!socketReady()) return;

  JsonDocument d;
  d["type"] = "sensor";
  d["device_id"] = DEVICE_ID;
  d["gps_fix"] = gpsFix;
  d["satellites"] = satellites;
  d["gps_age_ms"] = gps.location.isValid() ? (int32_t)gps.location.age() : -1;

  if (gpsFix) {
    d["latitude"] = latitude;
    d["longitude"] = longitude;
    d["gps_time"] = gps.date.isValid() && gps.time.isValid()
      ? String(gps.date.year()) + "-" + String(gps.date.month()) + "-" + String(gps.date.day()) + "T" +
        String(gps.time.hour()) + ":" + String(gps.time.minute()) + ":" + String(gps.time.second())
      : "";
    d["altitude_m"] = gps.altitude.isValid() ? gps.altitude.meters() : 0;
    d["speed_kmph"] = gps.speed.isValid() ? gps.speed.kmph() : 0;
    d["hdop"] = gps.hdop.isValid() ? gps.hdop.hdop() : 0;
  }

  d["mic_peak_to_peak"] = micPeakToPeak;
  d["ads_a0_raw"] = adsA0;
  d["accel_x"] = ax;
  d["accel_y"] = ay;
  d["accel_z"] = az;
  d["gyro_x"] = gx;
  d["gyro_y"] = gy;
  d["gyro_z"] = gz;
  d["temperature_c"] = tempC;

  String out;
  serializeJson(d, out);
  if (ws.sendTXT(out)) {
    Serial.printf("Sensor update sent | GPS=%s | sats=%lu | lat=%.6f | lon=%.6f\n",
      gpsFix ? "FIX" : "NO FIX", (unsigned long)satellites,
      gpsFix ? latitude : 0.0, gpsFix ? longitude : 0.0);
  } else {
    Serial.println("Sensor update socket send failed");
  }
}

// ===================== ROUTINE COMPLETION =====================
void sendRoutineCompletion() {
  if (activeRoutineId <= 0 || activeRoutineRunId.length() == 0) {
    Serial.println("DONE ignored: no active scheduled routine");
    showMsg("No active routine", "Wait for reminder");
    routineDoneRequested = false;
    saraPrefs.putBool("doneRequested", false);
    return;
  }
  if (!routineDoneRequested) {
    routineDoneRequested = true;
    saraPrefs.putBool("doneRequested", true);
  }
  if (!socketReady()) {
    routineCompletionPending = false;
    saraPrefs.putBool("completionPending", false);
    Serial.println("DONE saved locally; waiting for authenticated connection");
    showMsg("Completion saved", "Waiting for network");
    return;
  }

  JsonDocument d;
  d["type"] = "routine_complete";
  d["device_id"] = DEVICE_ID;
  d["routine_id"] = activeRoutineId;
  d["run_id"] = activeRoutineRunId.toInt();
  d["message"] = "Child pressed DONE";
  String out;
  serializeJson(d, out);

  bool ok = ws.sendTXT(out);
  if (ok) {
    routineCompletionPending = true;
    saraPrefs.putBool("completionPending", true);
    Serial.printf("DONE sent: routine=%ld run=%s\n", (long)activeRoutineId, activeRoutineRunId.c_str());
    showMsg("Task completed", "Waiting for confirmation");
  } else {
    routineCompletionPending = false;
    saraPrefs.putBool("completionPending", false);
    Serial.println("DONE send failed; will retry after reconnect");
    showMsg("Completion saved", "Will retry online");
  }
}

// ===================== BACKEND MESSAGE HANDLER =====================
void handleServerText(const String& s) {
  Serial.println("Backend: " + s);
  JsonDocument d;
  if (deserializeJson(d, s)) {
    Serial.println("Backend sent non-JSON text");
    return;
  }

  const char* type = d["type"] | "";
  const char* reply = d["text"] | d["reply"] | "";
  const char* transcript = d["transcript"] | "";
  const char* action = d["action"] | "";
  const char* source = d["source"] | "";
  int track = d["track"] | 0;

  if (strlen(transcript)) Serial.printf("Child said: %s\n", transcript);
  if (strlen(reply)) {
    lastReply = reply;
    showMsg("Sara:", lastReply.substring(0, 80));
  }

  // Only a newly delivered scheduled occurrence can authorize playback.
  bool isRoutineMessage = (!strcmp(source, "schedule") || d["routine_id"].is<int>());
  if (isRoutineMessage) {
    int32_t incomingRoutineId = d["routine_id"] | 0;
    long incomingRunIdNum = d["run_id"] | 0;
    String incomingRunId = String(incomingRunIdNum);
    const char* title = d["routine_title"] | "";

    if (incomingRoutineId <= 0 || incomingRunIdNum <= 0) {
      Serial.println("Routine rejected: invalid routine_id/run_id");
    } else if (incomingRunId == lastPlayedRoutineRunId) {
      Serial.printf("Duplicate routine occurrence ignored: %s\n", incomingRunId.c_str());
    } else {
      activeRoutineId = incomingRoutineId;
      activeRoutineRunId = incomingRunId;
      activeRoutineTitle = title;
      if (!activeRoutineTitle.length()) activeRoutineTitle = reply;
      routineCompletionPending = false;
      routineDoneRequested = false;

      // Persist occurrence before audio so reboot cannot replay it.
      lastPlayedRoutineRunId = incomingRunId;
      saraPrefs.putString("lastRunId", lastPlayedRoutineRunId);
      saraPrefs.putInt("activeId", activeRoutineId);
      saraPrefs.putString("activeRunId", activeRoutineRunId);
      saraPrefs.putString("activeTitle", activeRoutineTitle);
      saraPrefs.putBool("completionPending", false);
      saraPrefs.putBool("doneRequested", false);

      Serial.printf("NEW ROUTINE: id=%ld run=%s title=%s\n",
        (long)activeRoutineId, activeRoutineRunId.c_str(), activeRoutineTitle.c_str());
      showMsg("Routine reminder", activeRoutineTitle.substring(0, 20));
      if (track >= 1 && track <= 99) playRoutineTrack((uint16_t)track);
      else Serial.println("No valid routine track; DFPlayer remains silent");
    }

    if (socketReady()) {
      JsonDocument ack;
      ack["type"] = "routine_received";
      ack["routine_id"] = incomingRoutineId;
      ack["run_id"] = incomingRunIdNum;
      String ackText;
      serializeJson(ack, ackText);
      ws.sendTXT(ackText);
    }
  }

  if (!strcmp(action, "display") && strlen(reply)) showMsg(reply);

  // Never execute generic backend audio commands.
  if ((!strcmp(type, "sara_action") && !strcmp(action, "play_track")) ||
      !strcmp(type, "play_prompt")) {
    Serial.println("BLOCKED: generic backend audio command");
  }

  if (!strcmp(type, "routine_complete_ack")) {
    bool completed = d["completed"] | false;
    String ackRunId = String((long)(d["run_id"] | 0));
    if (completed && activeRoutineId > 0 && ackRunId == activeRoutineRunId) {
      Serial.printf("Routine completion confirmed: run=%s\n", ackRunId.c_str());
      activeRoutineId = 0;
      activeRoutineRunId = "";
      activeRoutineTitle = "";
      routineCompletionPending = false;
      routineDoneRequested = false;
      saraPrefs.putInt("activeId", 0);
      saraPrefs.putString("activeRunId", "");
      saraPrefs.putString("activeTitle", "");
      saraPrefs.putBool("completionPending", false);
      saraPrefs.putBool("doneRequested", false);
      showMsg("Routine completed", "Waiting for next task");
    } else if (!completed) {
      routineCompletionPending = false;
      saraPrefs.putBool("completionPending", false);
      Serial.println("Backend rejected DONE: no matching routine occurrence");
      showMsg("Completion not saved", "Routine not found");
    }
  }

  if (!strcmp(type, "sos_ack")) {
    bool locationAvailable = d["location_available"] | false;
    const char* alertId = d["alert_id"] | "";
    // Clear only if this acknowledgement belongs to our currently queued alert.
    if (pendingSOS && (strlen(alertId) == 0 || pendingSOSAlertId == String(alertId))) {
      pendingSOS = false;
      pendingSOSAlertId = "";
      saraPrefs.putBool("pendingSOS", false);
      saraPrefs.putString("pendingSOSId", "");
    }
    Serial.printf("Backend stored SOS alert. Location available=%s\n", locationAvailable ? "yes" : "no");
    showMsg("SOS received", "Backend alert saved");
  }
}

// ===================== WEBSOCKET =====================
void wsEvent(WStype_t t, uint8_t* p, size_t n) {
  if (t == WStype_CONNECTED) {
    Serial.println("WebSocket connected; sending device authentication...");
    wsAuthenticated = false;
    JsonDocument auth;
    auth["type"] = "device_auth";
    auth["device_id"] = DEVICE_ID;
    auth["token"] = DEVICE_AUTH_TOKEN;
    String out;
    serializeJson(auth, out);
    ws.sendTXT(out);
    Serial.println("Authentication frame sent; waiting for backend greeting");
  }
  else if (t == WStype_DISCONNECTED) {
    wsAuthenticated = false;
    Serial.println("WebSocket disconnected");
  }
  else if (t == WStype_ERROR) {
    wsAuthenticated = false;
    Serial.println("WebSocket error");
  }
  else if (t == WStype_TEXT) {
    String s;
    s.reserve(n + 1);
    for (size_t i = 0; i < n; i++) s += (char)p[i];

    // The supplied backend sends its first JSON greeting only AFTER it has
    // accepted the device_auth token. That first frame is our auth confirmation.
    if (!wsAuthenticated) {
      wsAuthenticated = true;
      Serial.println("BACKEND AUTHENTICATION CONFIRMED");
      digitalWrite(LED_PIN, HIGH);
      // First handle the greeting, then retry queued work.
      handleServerText(s);
      sendPendingSOS();
      if (routineDoneRequested) {
        routineCompletionPending = false;
        saraPrefs.putBool("completionPending", false);
        sendRoutineCompletion();
      }
      return;
    }
    handleServerText(s);
  }
}

void startWS() {
  if (wsStarted || WiFi.status() != WL_CONNECTED) return;
  ws.onEvent(wsEvent);
  ws.setReconnectInterval(5000);
  ws.enableHeartbeat(15000, 3000, 2);
  ws.beginSSL(RENDER_HOST, RENDER_PORT, RENDER_WS_PATH);
  wsStarted = true;
  Serial.println("WebSocket client started");
}

// ===================== WIFI / CLOCK =====================
void connectWiFi() {
  if (!strlen(WIFI_SSID) || !strcmp(WIFI_SSID, "YOUR_WIFI_NAME")) {
    Serial.println("Set Wi-Fi credentials in USER SETTINGS first");
    return;
  }
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  Serial.print("Connecting Wi-Fi");
  unsigned long started = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - started < 15000) {
    delay(300);
    Serial.print(".");
  }
  Serial.println();
  if (WiFi.status() == WL_CONNECTED) {
    Serial.print("Wi-Fi IP: ");
    Serial.println(WiFi.localIP());
    digitalWrite(LED_PIN, HIGH);
    tsClient.setInsecure(); // TLS certificate verification disabled; use only as current deployment workaround.
    ThingSpeak.begin(tsClient);
    startWS();
    lastClock = 0;
  } else {
    digitalWrite(LED_PIN, LOW);
    Serial.println("Wi-Fi connection failed");
  }
}

void syncClock() {
  if (WiFi.status() != WL_CONNECTED) return;
  configTime(19800, 0, "pool.ntp.org", "time.google.com", "time.nist.gov");
  lastClock = millis();
  struct tm ti;
  Serial.print("Syncing IST clock");
  for (int i = 0; i < 15; i++) {
    if (getLocalTime(&ti, 500)) {
      clockOK = true;
      Serial.printf("\nIST %02d:%02d:%02d\n", ti.tm_hour, ti.tm_min, ti.tm_sec);
      return;
    }
    Serial.print(".");
  }
  clockOK = false;
  Serial.println("\nNTP not ready; schedule is handled by backend");
}

// ===================== SENSOR READING =====================
void readSensors() {
  while (gpsSerial.available()) gps.encode(gpsSerial.read());
  gpsFix = gps.location.isValid() && gps.location.age() < 5000;
  if (gpsFix) {
    latitude = gps.location.lat();
    longitude = gps.location.lng();
  }
  if (gps.satellites.isValid()) satellites = gps.satellites.value();

  if (mpuOK) {
    sensors_event_t a, g, t;
    mpu.getEvent(&a, &g, &t);
    ax = a.acceleration.x; ay = a.acceleration.y; az = a.acceleration.z;
    gx = g.gyro.x; gy = g.gyro.y; gz = g.gyro.z;
    tempC = t.temperature;
  }
  if (adsOK) adsA0 = ads.readADC_SingleEnded(0);

  int lo = 4095, hi = 0;
  for (int i = 0; i < 80; i++) {
    int v = analogRead(MIC_PIN);
    if (v < lo) lo = v;
    if (v > hi) hi = v;
    delayMicroseconds(120);
  }
  micPeakToPeak = hi - lo;
}

// ===================== THINGSPEAK =====================
void sendTelemetry() {
  if (WiFi.status() != WL_CONNECTED || TS_TELEMETRY_CHANNEL_ID == 0 ||
      !strlen(TS_WRITE_API_KEY) || !strcmp(TS_WRITE_API_KEY, "YOUR_THINGSPEAK_WRITE_KEY")) return;
  ThingSpeak.setField(1, gpsFix ? (float)latitude : 0.0f);
  ThingSpeak.setField(2, gpsFix ? (float)longitude : 0.0f);
  ThingSpeak.setField(3, (long)satellites);
  ThingSpeak.setField(4, ax);
  ThingSpeak.setField(5, ay);
  ThingSpeak.setField(6, az);
  ThingSpeak.setField(7, gx);
  ThingSpeak.setField(8, tempC);
  int result = ThingSpeak.writeFields(TS_TELEMETRY_CHANNEL_ID, TS_WRITE_API_KEY);
  Serial.printf("ThingSpeak telemetry result: %d\n", result);
}

// ThingSpeak commands are telemetry/log events only; never authorize audio.
void pollCommands() {
  if (WiFi.status() != WL_CONNECTED || TS_COMMAND_CHANNEL_ID == 0 ||
      !strlen(TS_READ_API_KEY) || !strcmp(TS_READ_API_KEY, "YOUR_THINGSPEAK_READ_KEY")) return;
  String command = ThingSpeak.readStringField(TS_COMMAND_CHANNEL_ID, 1, TS_READ_API_KEY);
  command.trim();
  if (!command.length() || command == lastCommandText) return;
  lastCommandText = command;
  Serial.printf("ThingSpeak command received; audio blocked: %s\n", command.c_str());
  sendEvent("thingspeak_command", command.c_str());
}

// ===================== MICROPHONE WAV =====================
void makeWavHeader(uint8_t* h, uint32_t dataBytes) {
  memcpy(h, "RIFF", 4);
  uint32_t riff = dataBytes + 36;
  memcpy(h + 4, &riff, 4);
  memcpy(h + 8, "WAVE", 4);
  memcpy(h + 12, "fmt ", 4);
  uint32_t fmt = 16;
  memcpy(h + 16, &fmt, 4);
  uint16_t format = 1, channels = 1, bits = 16;
  uint32_t rate = SAMPLE_RATE, byteRate = SAMPLE_RATE * 2;
  uint16_t align = 2;
  memcpy(h + 20, &format, 2);
  memcpy(h + 22, &channels, 2);
  memcpy(h + 24, &rate, 4);
  memcpy(h + 28, &byteRate, 4);
  memcpy(h + 32, &align, 2);
  memcpy(h + 34, &bits, 2);
  memcpy(h + 36, "data", 4);
  memcpy(h + 40, &dataBytes, 4);
}

bool recordMic() {
  if (recording) return false;
  recording = true;
  showMsg("Listening...", "Speak now");
  Serial.println("Recording 3 seconds...");
  uint32_t sum = 0;
  for (int i = 0; i < 256; i++) {
    sum += analogRead(MIC_PIN);
    delayMicroseconds(150);
  }
  int dc = sum / 256;
  uint32_t nextSample = micros();
  int32_t peak = 0;
  for (size_t i = 0; i < SAMPLE_COUNT; i++) {
    while ((int32_t)(micros() - nextSample) < 0) delayMicroseconds(10);
    int32_t value = (analogRead(MIC_PIN) - dc) * 12;
    if (value > 30000) value = 30000;
    if (value < -30000) value = -30000;
    pcm[i] = (int16_t)value;
    int32_t magnitude = abs(value);
    if (magnitude > peak) peak = magnitude;
    nextSample += SAMPLE_PERIOD_US;
  }
  recording = false;
  Serial.printf("Audio captured: DC=%d peak=%ld samples=%u\n", dc, (long)peak, (unsigned)SAMPLE_COUNT);
  return true;
}

bool uploadMicWav() {
  if (!socketReady()) {
    showMsg("Voice captured", "Waiting for Wi-Fi");
    return false;
  }
  size_t total = 44 + PCM_BYTES;
  uint8_t* wav = (uint8_t*)malloc(total);
  if (!wav) {
    showMsg("Upload failed", "Low memory");
    Serial.println("WAV malloc failed");
    return false;
  }
  makeWavHeader(wav, PCM_BYTES);
  memcpy(wav + 44, pcm, PCM_BYTES);
  showMsg("Sending voice...", "To Sara AI");
  bool ok = ws.sendBIN(wav, total);
  Serial.printf("Voice WebSocket upload: %s (%u bytes)\n", ok ? "sent" : "failed", (unsigned)total);
  free(wav);
  if (!ok) showMsg("Voice send failed", "Check connection");
  return ok;
}

void captureAndUpload() {
  if (recordMic()) uploadMicWav();
}

// ===================== BUTTONS =====================
// Debounced active-LOW button edge detection. Each button is GPIO-to-GND.
struct ButtonState {
  int pin;
  bool lastReading;
  bool stableState;
  unsigned long lastChange;
  unsigned long lastPress;
  unsigned long debounceMs;
};

ButtonState startButton = {START_PIN, HIGH, HIGH, 0, 0, 45};
ButtonState sosButton   = {SOS_PIN, HIGH, HIGH, 0, 0, 45};
ButtonState doneButton  = {DONE_PIN, HIGH, HIGH, 0, 0, 45};

// Use primitive arguments rather than ButtonState& in the function
// signature. This avoids Arduino IDE auto-prototype ordering errors.
bool pressed(int pin,
             bool &lastReading,
             bool &stableState,
             unsigned long &lastChange,
             unsigned long &lastPress,
             unsigned long debounceMs) {
  bool reading = digitalRead(pin);

  if (reading != lastReading) {
    lastReading = reading;
    lastChange = millis();
  }

  if (millis() - lastChange >= debounceMs && reading != stableState) {
    stableState = reading;
    if (stableState == LOW && millis() - lastPress > 300) {
      lastPress = millis();
      return true;
    }
  }

  return false;
}

void buttons() {
  if (pressed(startButton.pin, startButton.lastReading, startButton.stableState,
              startButton.lastChange, startButton.lastPress, startButton.debounceMs)) {
    Serial.println("BUTTON: START pressed (GPIO33)");
    if (socketReady()) {
      sendEvent("start", "Child pressed START");
      captureAndUpload();
    } else {
      showMsg("Voice unavailable", "Connect to Wi-Fi");
      Serial.println("START blocked: backend not authenticated; no offline audio");
    }
  }

  if (pressed(sosButton.pin, sosButton.lastReading, sosButton.stableState,
              sosButton.lastChange, sosButton.lastPress, sosButton.debounceMs)) {
    Serial.println("BUTTON: SOS pressed (GPIO27)");
    showMsg("SOS ACTIVATED", "Sending parent alert");
    sendEvent("sos", "SOS button pressed");
    Serial.println("SOS requested; no MP3 playback");
  }

  if (pressed(doneButton.pin, doneButton.lastReading, doneButton.stableState,
              doneButton.lastChange, doneButton.lastPress, doneButton.debounceMs)) {
    Serial.println("BUTTON: DONE pressed (GPIO32)");
    if (activeRoutineId > 0 && !routineDoneRequested) {
      showMsg("Task completed", "Sending completion");
      sendRoutineCompletion();
    } else if (activeRoutineId <= 0) {
      showMsg("No active routine", "Wait for reminder");
      Serial.println("DONE ignored: no active scheduled routine");
    } else {
      Serial.println("DONE already requested; waiting for backend acknowledgement");
    }
  }
}

// ===================== SETUP =====================
void setup() {
  Serial.begin(115200);
  delay(500);
  Serial.println("\n=== SARA AI V3 ROUTINE-ONLY AUDIO - FIXED ===");

  saraPrefs.begin("sara", false);
  activeRoutineId = saraPrefs.getInt("activeId", 0);
  activeRoutineRunId = saraPrefs.getString("activeRunId", "");
  activeRoutineTitle = saraPrefs.getString("activeTitle", "");
  lastPlayedRoutineRunId = saraPrefs.getString("lastRunId", "");
  routineCompletionPending = saraPrefs.getBool("completionPending", false);
  routineDoneRequested = saraPrefs.getBool("doneRequested", false);
  pendingSOS = saraPrefs.getBool("pendingSOS", false);
  pendingSOSAlertId = saraPrefs.getString("pendingSOSId", "");

  pinMode(LED_PIN, OUTPUT);
  digitalWrite(LED_PIN, LOW);
  pinMode(START_PIN, INPUT_PULLUP);
  pinMode(SOS_PIN, INPUT_PULLUP);
  pinMode(DONE_PIN, INPUT_PULLUP);
  pinMode(DF_BUSY, INPUT_PULLUP);
  analogReadResolution(12);
  analogSetPinAttenuation(MIC_PIN, ADC_11db);

  Wire.begin(SDA_PIN, SCL_PIN);

  oledOK = oled.begin(SSD1306_SWITCHCAPVCC, 0x3C);
  Serial.println(oledOK ? "OLED OK" : "OLED missing");
  if (oledOK) showMsg("Starting...");

  adsOK = ads.begin(0x48);
  Serial.println(adsOK ? "ADS1115 OK" : "ADS1115 missing");

  mpuOK = mpu.begin(0x68);
  if (mpuOK) {
    mpu.setAccelerometerRange(MPU6050_RANGE_8_G);
    mpu.setGyroRange(MPU6050_RANGE_500_DEG);
    mpu.setFilterBandwidth(MPU6050_BAND_21_HZ);
  }
  Serial.println(mpuOK ? "MPU6050 OK" : "MPU6050 missing");

  // GPS UART1 — do not change these pins if this is the working GPS wiring.
  gpsSerial.begin(9600, SERIAL_8N1, GPS_RX, GPS_TX);
  Serial.printf("GPS UART1: ESP32 RX=%d, TX=%d, 9600 baud\n", GPS_RX, GPS_TX);

  // DFPlayer UART2 — separate pins from GPS.
  dfSerial.begin(9600, SERIAL_8N1, DF_RX, DF_TX);
  Serial.printf("DFPlayer UART2: ESP32 RX=%d, TX=%d, 9600 baud\n", DF_RX, DF_TX);
  delay(800);
  playerOK = player.begin(dfSerial, true, true);
  if (playerOK) {
    player.outputDevice(DFPLAYER_DEVICE_SD);
    player.stop();
    delay(250);
    player.disableLoopAll();
    player.disableLoop();
    player.stop();
    player.volume(22);
    Serial.println("DFPlayer ready: silent / routine-only mode");
  } else {
    Serial.println("DFPlayer not detected; all audio remains unavailable");
  }

  showMsg("Sara AI ready", "Waiting for routine");
  Serial.println("Button wiring: GPIO33 START, GPIO27 SOS, GPIO32 DONE; each button to GND");
  Serial.println("No startup audio. Waiting for Wi-Fi and scheduled routine.");
}

// ===================== MAIN LOOP =====================
void loop() {
  if (wsStarted) ws.loop();

  if (WiFi.status() != WL_CONNECTED && millis() - lastWiFi >= WIFI_RETRY_MS) {
    lastWiFi = millis();
    connectWiFi();
  }

  if (WiFi.status() == WL_CONNECTED && (!clockOK || millis() - lastClock >= CLOCK_RETRY_MS)) {
    syncClock();
  }

  buttons();

  if (millis() - lastSensor >= SENSOR_MS) {
    lastSensor = millis();
    readSensors();
  }

  if (millis() - lastTelemetry >= TELEMETRY_MS) {
    lastTelemetry = millis();
    sendTelemetry();
  }

  if (millis() - lastCommand >= COMMAND_MS) {
    lastCommand = millis();
    pollCommands();
  }

  if (millis() - lastGPSUpload >= GPS_UPLOAD_MS) {
    lastGPSUpload = millis();
    sendSensorUpdate();
  }

  static unsigned long lastDisplay = 0;
  if (millis() - lastDisplay >= 1000) {
    lastDisplay = millis();
    renderDisplay();
  }

  delay(2);
}
