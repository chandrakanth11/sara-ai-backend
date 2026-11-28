/*
  SARA AI - ESP32 DEVKIT V1 / ESP32-WROOM-DA
  Two-way voice + GPS + OLED + SOS + routine completion

  AUDIO PROTOCOL (chunked live transport):
    ESP32 sends audio_start JSON, then 8 kHz mono signed 16-bit PCM binary
    chunks while the microphone is being sampled, then audio_end JSON.
    Backend returns 24 kHz mono signed 16-bit PCM little-endian binary chunks.
    This streams the transport in both directions; speech recognition and TTS
    are still turn-based (the backend responds after audio_end).
    ESP32 playback: classic ESP32 internal DAC on GPIO25 (8-bit output).
    GPIO25 -> HW-104 analog L input. Common GND.
    IMPORTANT: this is a basic/low-fidelity DAC path, not I2S quality.

  BUTTONS:
    START = GPIO27 (push-to-talk; verify this input on your board)
    SOS   = GPIO33 (latest tested working SOS input)
    DONE  = GPIO32
    Buttons connect their GPIO to GND; INPUT_PULLUP enabled.

  GPS UART1: ESP32 RX16 <- GPS TX; ESP32 TX17 -> GPS RX (optional)
  MAX4466 OUT -> GPIO34
  OLED SSD1306 0x3C + MPU6050 0x68 + optional ADS1115 0x48 on I2C 21/22

  No DFPlayer, no SD card, no offline MP3 commands.
  Fill Wi-Fi and device token below. Never paste secrets into public code.
*/

#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <WebSocketsClient.h>
#include <ArduinoJson.h>
#include <Wire.h>
#include <Preferences.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
#include <Adafruit_ADS1X15.h>
#include <Adafruit_MPU6050.h>
#include <Adafruit_Sensor.h>
#include <TinyGPSPlus.h>

// Button type must be declared before functions (Arduino IDE auto-prototypes).
struct Button {
  int pin;
  bool lastReading;
  bool stableState;
  unsigned long changedAt;
  unsigned long lastPressedAt;
};


// -------- USER SETTINGS --------
const char* WIFI_SSID = "YOUR_WIFI_NAME";
const char* WIFI_PASSWORD = "YOUR_WIFI_PASSWORD";
const char* RENDER_HOST = "sara-ai-backend-p5mb.onrender.com";
const uint16_t RENDER_PORT = 443;
const char* DEVICE_ID = "ESP32_001";
const char* DEVICE_AUTH_TOKEN = "YOUR_DEVICE_AUTH_TOKEN";
const char* RENDER_WS_PATH = "/ws/voice/ESP32_001";
const unsigned long TS_TELEMETRY_CHANNEL_ID = 3453057; // enter telemetry channel ID, or 0 to disable
const char* TS_WRITE_API_KEY = "";
const unsigned long TS_COMMAND_CHANNEL_ID = 0; // use a separate command channel ID, or 0 to disable
const char* TS_READ_API_KEY = "";

// ---------------- PIN MAP ----------------
static const int I2C_SDA = 21;
static const int I2C_SCL = 22;
static const int GPS_RX_PIN = 16;
static const int GPS_TX_PIN = 17;
static const int MIC_PIN = 34;
static const int AUDIO_DAC_LEFT_PIN = 26;  // DAC2 on classic ESP32 -> HW-104 L input
static const int AUDIO_DAC_RIGHT_PIN = 25; // DAC1 on classic ESP32 -> HW-104 R input
static const int START_PIN = 27;
static const int SOS_PIN = 33;
static const int DONE_PIN = 32;
static const int STATUS_LED = 2;

// ---------------- AUDIO SETTINGS ----------------
static const uint32_t MIC_SAMPLE_RATE = 8000;
static const uint32_t MIC_RECORD_SECONDS = 3;
static const size_t MIC_SAMPLES = MIC_SAMPLE_RATE * MIC_RECORD_SECONDS;
static const size_t MIC_PCM_BYTES = MIC_SAMPLES * sizeof(int16_t);
static const uint32_t MIC_SAMPLE_PERIOD_US = 1000000UL / MIC_SAMPLE_RATE;

// Backend TTS format documented in VOICE_UPGRADE_README.md
static const uint32_t TTS_SAMPLE_RATE = 24000;
static const uint32_t TTS_SAMPLE_PERIOD_US = 1000000UL / TTS_SAMPLE_RATE;
static const size_t MAX_INCOMING_AUDIO_FRAME = 8192;

// ---------------- HARDWARE ----------------
Adafruit_SSD1306 display(128, 64, &Wire, -1);
Adafruit_MPU6050 mpu;
Adafruit_ADS1115 ads;
TinyGPSPlus gps;
HardwareSerial gpsSerial(1);
WebSocketsClient ws;
Preferences prefs;

// ---------------- STATE ----------------
bool oledOK = false;
bool mpuOK = false;
bool adsOK = false;
bool wsStarted = false;
bool wsAuthenticated = false;
bool recording = false;
bool playingAudio = false;

float accelX = 0, accelY = 0, accelZ = 0;
float gyroX = 0, gyroY = 0, gyroZ = 0, temperatureC = 0;
int16_t adsA0 = 0;
int micPeakToPeak = 0;

bool gpsFix = false;
double latitude = 0, longitude = 0;
uint32_t satellites = 0;

int activeRoutineId = 0;
String activeRunId = "";
String activeRoutineTitle = "";
String lastRunId = "";
bool doneRequested = false;

bool pendingSOS = false;
String pendingSOSId = "";

String oledStatus = "Sara AI starting";
String oledDetail = "";
String lastTranscript = "";
String lastReply = "";

unsigned long lastWiFiAttempt = 0;
unsigned long lastSensorRead = 0;
unsigned long lastGPSUpload = 0;
unsigned long lastTelemetry = 0;
unsigned long lastDisplay = 0;

int16_t micPCM[MIC_SAMPLES];

// ---------------- DISPLAY ----------------
void showStatus(const String& line1, const String& line2 = "") {
  oledStatus = line1;
  oledDetail = line2;
  if (!oledOK) return;

  display.clearDisplay();
  display.setTextSize(1);
  display.setTextColor(SSD1306_WHITE);
  display.setCursor(0, 0);
  display.println("SARA AI");
  display.println("----------------");
  display.println(oledStatus);
  if (oledDetail.length()) display.println(oledDetail);
  display.display();
}

void refreshDisplay() {
  if (!oledOK) return;
  display.clearDisplay();
  display.setTextSize(1);
  display.setTextColor(SSD1306_WHITE);
  display.setCursor(0, 0);
  display.println("SARA AI");
  display.println("----------------");
  display.println(oledStatus);
  if (oledDetail.length()) display.println(oledDetail);
  display.display();
}

// ---------------- UTILITIES ----------------
String makeId() {
  return String(DEVICE_ID) + "-" + String((uint32_t)esp_random(), HEX);
}

bool socketReady() {
  return WiFi.status() == WL_CONNECTED && wsStarted && wsAuthenticated;
}

void sendJson(JsonDocument& doc) {
  if (!socketReady()) return;
  String payload;
  serializeJson(doc, payload);
  ws.sendTXT(payload);
}

void makeWavHeader(uint8_t* h, uint32_t dataBytes) {
  memcpy(h, "RIFF", 4);
  uint32_t riffSize = dataBytes + 36;
  memcpy(h + 4, &riffSize, 4);
  memcpy(h + 8, "WAVE", 4);
  memcpy(h + 12, "fmt ", 4);
  uint32_t fmtSize = 16;
  memcpy(h + 16, &fmtSize, 4);
  uint16_t format = 1, channels = 1, bits = 16, blockAlign = 2;
  uint32_t sampleRate = MIC_SAMPLE_RATE, byteRate = MIC_SAMPLE_RATE * 2;
  memcpy(h + 20, &format, 2);
  memcpy(h + 22, &channels, 2);
  memcpy(h + 24, &sampleRate, 4);
  memcpy(h + 28, &byteRate, 4);
  memcpy(h + 32, &blockAlign, 2);
  memcpy(h + 34, &bits, 2);
  memcpy(h + 36, "data", 4);
  memcpy(h + 40, &dataBytes, 4);
}

// ---------------- MICROPHONE ----------------
bool recordMicrophone() {
  if (recording || !socketReady()) return false;

  recording = true;
  showStatus("Listening...", "Speak for 3 seconds");
  Serial.println("MIC: recording 3 seconds at 8 kHz");

  // Estimate MAX4466 DC bias. MAX4466 output is biased around mid-supply.
  uint32_t sum = 0;
  for (int i = 0; i < 256; ++i) {
    sum += analogRead(MIC_PIN);
    delayMicroseconds(150);
  }
  const int dc = (int)(sum / 256);

  JsonDocument startDoc;
  startDoc["type"] = "audio_start";
  startDoc["codec"] = "pcm_s16le";
  startDoc["sample_rate"] = MIC_SAMPLE_RATE;
  startDoc["channels"] = 1;
  String startJson;
  serializeJson(startDoc, startJson);
  if (!ws.sendTXT(startJson)) {
    recording = false;
    showStatus("Voice send failed", "Could not start stream");
    return false;
  }

  uint32_t nextSample = micros();
  int32_t peak = 0;
  const size_t chunkSamples = 256;
  size_t chunkStart = 0;

  for (size_t i = 0; i < MIC_SAMPLES; ++i) {
    while ((int32_t)(micros() - nextSample) < 0) {
      delayMicroseconds(5);
    }
    int32_t sample = ((int32_t)analogRead(MIC_PIN) - dc) * 12;
    sample = constrain(sample, -30000, 30000);
    micPCM[i] = (int16_t)sample;
    int32_t magnitude = abs(sample);
    if (magnitude > peak) peak = magnitude;
    nextSample += MIC_SAMPLE_PERIOD_US;

    if (((i + 1) % chunkSamples) == 0 || (i + 1) == MIC_SAMPLES) {
      const size_t count = i + 1 - chunkStart;
      const bool sent = ws.sendBIN((uint8_t*)&micPCM[chunkStart], count * sizeof(int16_t));
      if (!sent) {
        Serial.println("MIC: PCM chunk send failed");
        recording = false;
        return false;
      }
      chunkStart = i + 1;
    }
  }

  JsonDocument endDoc;
  endDoc["type"] = "audio_end";
  endDoc["sample_count"] = MIC_SAMPLES;
  String endJson;
  serializeJson(endDoc, endJson);
  ws.sendTXT(endJson);
  recording = false;
  Serial.printf("MIC: captured %u samples; DC=%d peak=%ld\n",
                (unsigned)MIC_SAMPLES, dc, (long)peak);
  return true;
}

bool uploadMicrophoneWav() {
  if (!socketReady()) return false;

  const size_t totalBytes = 44 + MIC_PCM_BYTES;
  uint8_t* wav = (uint8_t*)malloc(totalBytes);
  if (!wav) {
    Serial.println("MIC: unable to allocate WAV buffer");
    showStatus("Voice upload failed", "Memory unavailable");
    return false;
  }

  makeWavHeader(wav, MIC_PCM_BYTES);
  memcpy(wav + 44, micPCM, MIC_PCM_BYTES);

  showStatus("Sending voice...", "To Sara AI");
  bool sent = ws.sendBIN(wav, totalBytes);
  free(wav);

  Serial.printf("MIC: WAV WebSocket send %s (%u bytes)\n",
                sent ? "OK" : "FAILED", (unsigned)totalBytes);
  if (!sent) showStatus("Voice send failed", "Try again");
  return sent;
}

void captureAndSendVoice() {
  if (!socketReady()) {
    showStatus("Not connected", "Wait for Sara AI");
    Serial.println("START ignored: backend not authenticated");
    return;
  }
  recordMicrophone();
}

// ---------------- SPEAKER PLAYBACK ----------------
// Backend must send raw signed 16-bit little-endian mono PCM at 24 kHz.
// ESP32 classic DAC is only 8-bit, so the high byte is converted to unsigned.
void playIncomingPCM(uint8_t* data, size_t length) {
  if (!data || length < 2) return;
  if (length > MAX_INCOMING_AUDIO_FRAME) {
    Serial.println("TTS frame too large; skipped");
    return;
  }

  playingAudio = true;
  const uint32_t start = micros();

  for (size_t i = 0; i + 1 < length; i += 2) {
    int16_t sample = (int16_t)((uint16_t)data[i] | ((uint16_t)data[i + 1] << 8));
    uint8_t dacValue = (uint8_t)(((int32_t)sample >> 8) + 128);
    dacWrite(AUDIO_DAC_LEFT_PIN, dacValue);
    dacWrite(AUDIO_DAC_RIGHT_PIN, dacValue);

    // Pace each PCM sample at 24 kHz. WebSocket callback is held during playback.
    uint32_t target = start + (uint32_t)((i / 2) * TTS_SAMPLE_PERIOD_US);
    while ((int32_t)(micros() - target) < 0) {
      delayMicroseconds(1);
    }
  }

  dacWrite(AUDIO_DAC_LEFT_PIN, 128);  // quiet midpoint
  dacWrite(AUDIO_DAC_RIGHT_PIN, 128);
  playingAudio = false;
}

void sendDeviceEvent(const char* eventName, const char* message) {
  const bool sos = (strcmp(eventName, "sos") == 0);
  if (sos) {
    pendingSOS = true;
    if (!pendingSOSId.length()) pendingSOSId = makeId();
    prefs.putBool("pendingSOS", true);
    prefs.putString("pendingSOSId", pendingSOSId);
  }

  if (!socketReady()) {
    Serial.printf("EVENT queued locally: %s\n", eventName);
    return;
  }

  JsonDocument d;
  d["type"] = "device_event";
  d["device_id"] = DEVICE_ID;
  d["event"] = eventName;
  if (message && message[0]) d["message"] = message;
  if (sos) d["alert_id"] = pendingSOSId;

  d["gps_fix"] = gpsFix;
  d["satellites"] = satellites;
  if (gpsFix) {
    d["latitude"] = latitude;
    d["longitude"] = longitude;
    d["gps_age_ms"] = gps.location.age();
  }

  sendJson(d);
}

void retryPendingSOS() {
  if (!pendingSOS || !socketReady()) return;
  Serial.println("SOS: retrying same alert ID");
  sendDeviceEvent("sos", "SOS button pressed; retry after reconnect");
}

// ---------------- ROUTINE COMPLETION ----------------
void sendRoutineDone() {
  // Record every physical DONE press for the parent activity timeline.
  sendDeviceEvent("done", "DONE button pressed");
  if (activeRoutineId <= 0 || activeRunId.length() == 0) {
    showStatus("No active routine", "Wait for reminder");
    Serial.println("DONE ignored: no active routine");
    return;
  }
  if (doneRequested) {
    Serial.println("DONE already sent; waiting for acknowledgement");
    return;
  }
  if (!socketReady()) {
    showStatus("Not connected", "DONE not sent");
    Serial.println("DONE could not be sent: WebSocket unavailable");
    return;
  }

  JsonDocument d;
  d["type"] = "routine_complete";
  d["device_id"] = DEVICE_ID;
  d["routine_id"] = activeRoutineId;
  d["run_id"] = activeRunId.toInt();
  d["message"] = "Child pressed DONE";
  sendJson(d);

  doneRequested = true;
  prefs.putBool("doneRequested", true);
  showStatus("Completion sent", "Waiting for parent sync");
  Serial.printf("DONE sent: routine=%d run=%s\n",
                activeRoutineId, activeRunId.c_str());
}

// ---------------- SERVER TEXT ----------------
void handleServerText(const String& message) {
  JsonDocument d;
  DeserializationError err = deserializeJson(d, message);
  if (err) {
    Serial.println("WS: received non-JSON text frame");
    return;
  }

  const char* type = d["type"] | "";
  const char* textValue = d["text"] | d["reply"] | "";
  const char* transcript = d["transcript"] | "";
  const char* source = d["source"] | "";

  if (transcript[0]) {
    lastTranscript = transcript;
    Serial.printf("CHILD: %s\n", transcript);
  }
  if (textValue[0]) {
    lastReply = textValue;
    Serial.printf("SARA: %s\n", textValue);
    showStatus("Sara replied:", String(textValue).substring(0, 70));
  }

  // Routine delivery: persist run_id before acknowledging, preventing replay.
  const bool routineMessage = (strcmp(source, "schedule") == 0) ||
                              d["routine_id"].is<int>();
  if (routineMessage && d["routine_id"].is<int>() && d["run_id"].is<int>()) {
    int incomingRoutineId = d["routine_id"].as<int>();
    String incomingRunId = String(d["run_id"].as<long>());
    const char* title = d["routine_title"] | "Scheduled routine";

    if (incomingRoutineId > 0 && incomingRunId != "0" && incomingRunId != lastRunId) {
      activeRoutineId = incomingRoutineId;
      activeRunId = incomingRunId;
      activeRoutineTitle = title;
      doneRequested = false;

      lastRunId = incomingRunId;
      prefs.putString("lastRunId", lastRunId);
      prefs.putInt("activeId", activeRoutineId);
      prefs.putString("activeRunId", activeRunId);
      prefs.putString("activeTitle", activeRoutineTitle);
      prefs.putBool("doneRequested", false);

      Serial.printf("ROUTINE: id=%d run=%s title=%s\n",
                    activeRoutineId, activeRunId.c_str(), activeRoutineTitle.c_str());
      showStatus("Routine reminder", activeRoutineTitle.substring(0, 70));
    } else if (incomingRunId == lastRunId) {
      Serial.printf("ROUTINE duplicate ignored: %s\n", incomingRunId.c_str());
    }

    JsonDocument ack;
    ack["type"] = "routine_received";
    ack["routine_id"] = incomingRoutineId;
    ack["run_id"] = incomingRunId.toInt();
    sendJson(ack);
  }

  if (strcmp(type, "routine_complete_ack") == 0) {
    bool completed = d["completed"] | false;
    String ackRunId = String((long)(d["run_id"] | 0));
    if (completed && activeRoutineId > 0 && ackRunId == activeRunId) {
      Serial.printf("ROUTINE DONE confirmed: %s\n", ackRunId.c_str());
      activeRoutineId = 0;
      activeRunId = "";
      activeRoutineTitle = "";
      doneRequested = false;
      prefs.putInt("activeId", 0);
      prefs.putString("activeRunId", "");
      prefs.putString("activeTitle", "");
      prefs.putBool("doneRequested", false);
      showStatus("Routine completed", "Waiting for next task");
    } else if (!completed) {
      doneRequested = false;
      prefs.putBool("doneRequested", false);
      showStatus("DONE not confirmed", "Check routine status");
    }
  }

  if (strcmp(type, "sos_ack") == 0) {
    const char* alertId = d["alert_id"] | "";
    if (pendingSOS && (!alertId[0] || pendingSOSId == String(alertId))) {
      pendingSOS = false;
      pendingSOSId = "";
      prefs.putBool("pendingSOS", false);
      prefs.putString("pendingSOSId", "");
    }
    showStatus("SOS received", "Parent alert saved");
    Serial.println("SOS acknowledged by backend");
  }

  if (strcmp(type, "sara_action") == 0 || strcmp(type, "play_prompt") == 0) {
    Serial.println("Generic audio command ignored; only binary TTS frames play");
  }
}

// ---------------- WEBSOCKET ----------------
void websocketEvent(WStype_t event, uint8_t* payload, size_t length) {
  switch (event) {
    case WStype_CONNECTED: {
      wsAuthenticated = false;
      Serial.println("WS connected; authenticating device");
      JsonDocument auth;
      auth["type"] = "device_auth";
      auth["device_id"] = DEVICE_ID;
      auth["token"] = DEVICE_AUTH_TOKEN;
      String out;
      serializeJson(auth, out);
      ws.sendTXT(out);
      break;
    }

    case WStype_DISCONNECTED:
      wsAuthenticated = false;
      digitalWrite(STATUS_LED, LOW);
      Serial.println("WS disconnected");
      break;

    case WStype_ERROR:
      wsAuthenticated = false;
      Serial.println("WS error");
      break;

    case WStype_TEXT: {
      String textFrame;
      textFrame.reserve(length + 1);
      for (size_t i = 0; i < length; ++i) textFrame += (char)payload[i];

      if (!wsAuthenticated) {
        // The existing firmware's protocol treats the first server JSON frame
        // after device_auth as the authentication/greeting frame.
        wsAuthenticated = true;
        digitalWrite(STATUS_LED, HIGH);
        Serial.println("WS authenticated (first server frame received)");
        handleServerText(textFrame);
        retryPendingSOS();
      } else {
        handleServerText(textFrame);
      }
      break;
    }

    case WStype_BIN:
      if (wsAuthenticated) {
        Serial.printf("TTS binary frame: %u bytes\n", (unsigned)length);
        playIncomingPCM(payload, length);
      }
      break;

    default:
      break;
  }
}

void startWebSocket() {
  if (wsStarted || WiFi.status() != WL_CONNECTED) return;
  ws.onEvent(websocketEvent);
  ws.setReconnectInterval(5000);
  ws.enableHeartbeat(15000, 3000, 2);
  ws.beginSSL(RENDER_HOST, RENDER_PORT, RENDER_WS_PATH);
  wsStarted = true;
  Serial.println("WS client started");
}

// ---------------- WIFI ----------------
void connectWiFi() {
  if (WiFi.status() == WL_CONNECTED) return;
  if (!strcmp(WIFI_SSID, "YOUR_WIFI_NAME")) {
    Serial.println("Set WIFI_SSID and WIFI_PASSWORD in USER SETTINGS");
    return;
  }

  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  Serial.print("Wi-Fi connecting");
  unsigned long started = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - started < 12000) {
    delay(300);
    Serial.print(".");
  }
  Serial.println();

  if (WiFi.status() == WL_CONNECTED) {
    Serial.print("Wi-Fi IP: ");
    Serial.println(WiFi.localIP());
    digitalWrite(STATUS_LED, HIGH);
    startWebSocket();
    configTime(19800, 0, "pool.ntp.org", "time.google.com");
  } else {
    digitalWrite(STATUS_LED, LOW);
    Serial.println("Wi-Fi connection failed");
  }
}

// ---------------- GPS / SENSORS ----------------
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
    accelX = a.acceleration.x;
    accelY = a.acceleration.y;
    accelZ = a.acceleration.z;
    gyroX = g.gyro.x;
    gyroY = g.gyro.y;
    gyroZ = g.gyro.z;
    temperatureC = t.temperature;
  }

  if (adsOK) adsA0 = ads.readADC_SingleEnded(0);

  int low = 4095, high = 0;
  for (int i = 0; i < 80; ++i) {
    int value = analogRead(MIC_PIN);
    if (value < low) low = value;
    if (value > high) high = value;
    delayMicroseconds(120);
  }
  micPeakToPeak = high - low;
}

void uploadSensorUpdate() {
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
    d["altitude_m"] = gps.altitude.isValid() ? gps.altitude.meters() : 0;
    d["speed_kmph"] = gps.speed.isValid() ? gps.speed.kmph() : 0;
  }
  d["mic_peak_to_peak"] = micPeakToPeak;
  d["ads_a0_raw"] = adsA0;
  d["accel_x"] = accelX;
  d["accel_y"] = accelY;
  d["accel_z"] = accelZ;
  d["gyro_x"] = gyroX;
  d["gyro_y"] = gyroY;
  d["gyro_z"] = gyroZ;
  d["temperature_c"] = temperatureC;
  sendJson(d);
}

// ---------------- BUTTONS ----------------
Button startButton = {START_PIN, HIGH, HIGH, 0, 0};
Button sosButton   = {SOS_PIN, HIGH, HIGH, 0, 0};
Button doneButton  = {DONE_PIN, HIGH, HIGH, 0, 0};

bool wasPressed(Button& b) {
  bool reading = digitalRead(b.pin);
  if (reading != b.lastReading) {
    b.lastReading = reading;
    b.changedAt = millis();
  }
  if (millis() - b.changedAt > 45 && reading != b.stableState) {
    b.stableState = reading;
    if (b.stableState == LOW && millis() - b.lastPressedAt > 300) {
      b.lastPressedAt = millis();
      return true;
    }
  }
  return false;
}

void handleButtons() {
  if (!playingAudio && wasPressed(startButton)) {
    Serial.println("BUTTON START: push-to-talk");
    captureAndSendVoice();
  }

  if (wasPressed(sosButton)) {
    Serial.println("BUTTON SOS pressed");
    showStatus("SOS ACTIVATED", "Sending parent alert");
    sendDeviceEvent("sos", "SOS button pressed");
  }

  if (wasPressed(doneButton)) {
    Serial.println("BUTTON DONE pressed");
    sendRoutineDone();
  }
}

// ---------------- SETUP ----------------
void setup() {
  Serial.begin(115200);
  delay(400);
  Serial.println("\n=== SARA AI VOICE FIRMWARE ===");

  prefs.begin("sara", false);
  activeRoutineId = prefs.getInt("activeId", 0);
  activeRunId = prefs.getString("activeRunId", "");
  activeRoutineTitle = prefs.getString("activeTitle", "");
  lastRunId = prefs.getString("lastRunId", "");
  doneRequested = prefs.getBool("doneRequested", false);
  pendingSOS = prefs.getBool("pendingSOS", false);
  pendingSOSId = prefs.getString("pendingSOSId", "");

  pinMode(STATUS_LED, OUTPUT);
  digitalWrite(STATUS_LED, LOW);
  pinMode(START_PIN, INPUT_PULLUP);
  pinMode(SOS_PIN, INPUT_PULLUP);
  pinMode(DONE_PIN, INPUT_PULLUP);

  analogReadResolution(12);
  analogSetPinAttenuation(MIC_PIN, ADC_11db);
  dacWrite(AUDIO_DAC_LEFT_PIN, 128);
  dacWrite(AUDIO_DAC_RIGHT_PIN, 128);

  Wire.begin(I2C_SDA, I2C_SCL);
  oledOK = display.begin(SSD1306_SWITCHCAPVCC, 0x3C);
  Serial.println(oledOK ? "OLED OK" : "OLED not detected");
  if (oledOK) showStatus("Booting...");

  mpuOK = mpu.begin(0x68);
  if (mpuOK) {
    mpu.setAccelerometerRange(MPU6050_RANGE_8_G);
    mpu.setGyroRange(MPU6050_RANGE_500_DEG);
    mpu.setFilterBandwidth(MPU6050_BAND_21_HZ);
  }
  Serial.println(mpuOK ? "MPU6050 OK" : "MPU6050 not detected");

  adsOK = ads.begin(0x48);
  Serial.println(adsOK ? "ADS1115 OK" : "ADS1115 not detected (optional)");

  gpsSerial.begin(9600, SERIAL_8N1, GPS_RX_PIN, GPS_TX_PIN);
  Serial.printf("GPS UART1 ready: RX=%d TX=%d at 9600 baud\n",
                GPS_RX_PIN, GPS_TX_PIN);

  Serial.println("Audio output: GPIO26 DAC2 -> HW-104 L; GPIO25 DAC1 -> HW-104 R");
  Serial.println("No DFPlayer / no SD card / no offline MP3 playback");
  Serial.println("Buttons: START=GPIO27, SOS=GPIO33, DONE=GPIO32 (active LOW to GND)");
  showStatus("Sara AI ready", "Connecting Wi-Fi");
}

// ---------------- MAIN LOOP ----------------
void loop() {
  if (wsStarted) ws.loop();

  if (WiFi.status() != WL_CONNECTED &&
      millis() - lastWiFiAttempt >= 10000) {
    lastWiFiAttempt = millis();
    connectWiFi();
  }

  handleButtons();

  if (millis() - lastSensorRead >= 250) {
    lastSensorRead = millis();
    readSensors();
  }

  if (millis() - lastGPSUpload >= 5000) {
    lastGPSUpload = millis();
    uploadSensorUpdate();
  }

  if (millis() - lastDisplay >= 1000) {
    lastDisplay = millis();
    refreshDisplay();
  }

  delay(2);
}
