/*
 SARA AI V3 - COMPANION + LEARNING + MOOD + OFFLINE SHORTCUTS
 Board: ESP32 Dev Module | Device: ESP32_001

 Includes OLED, ADS1115, MPU6050, NEO-6M GPS, MAX4466 mic, DFPlayer,
 START/SOS/DONE buttons, Wi-Fi, Render WebSocket events, WAV voice upload,
 backend-scheduled parent routines, periodic GPS updates, ThingSpeak telemetry, companion voice routing,
 learning/mood intent routing and local offline button-to-MP3 shortcuts.

 IMPORTANT:
 - Fill Wi-Fi and ThingSpeak settings below. Rotate any credentials previously
   exposed in source/chat; never commit secrets to GitHub.
 - Audio is uploaded as WAV over the authenticated Render WebSocket. Backend
   returns recognized text, Sara reply text and a local DFPlayer track number.
 - No new audio-output hardware is used. DFPlayer plays existing MP3 fallback
   tracks; it cannot play arbitrary generated TTS audio from the WebSocket.
 - Parent-created routines are scheduled by the Render backend in Asia/Kolkata
   time and delivered with a unique occurrence ID over the authenticated WebSocket.
 - The routine's selected MP3 plays once per occurrence. DONE reports completion
   for that exact occurrence; it never plays a generic/static DONE track.
 - Routine IDs and the last played occurrence are saved in ESP32 Preferences so
   reconnects/reboots do not replay the same routine audio.
 - GPS location/satellite status is sent to the backend every 15 seconds.
 - Offline START-button shortcuts: one tap welcome, two taps water, three taps study,
   hold to repeat the last local track. These are button shortcuts, not offline speech recognition.
 - The MAX4466 recording signal must reach GPIO34. ADS1115 A0 is only a
   slow microphone-level monitor; it cannot capture speech audio at 8 kHz.
 - Set ThingSpeak channel IDs to 0 to disable. Use separate telemetry/command channels.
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

// -------- USER SETTINGS --------
const char* WIFI_SSID = "YOUR_WIFI_NAME";
const char* WIFI_PASSWORD = "YOUR_WIFI_PASSWORD";
const char* RENDER_HOST = "sara-ai-backend-p5mb.onrender.com";
const uint16_t RENDER_PORT = 443;
const char* DEVICE_ID = "ESP32_001";
const char* DEVICE_AUTH_TOKEN = "PASTE_DEVICE_AUTH_TOKEN_FROM_RENDER";
const char* RENDER_WS_PATH = "/ws/voice/ESP32_001";
const unsigned long TS_TELEMETRY_CHANNEL_ID = 3453057; // enter telemetry channel ID, or 0 to disable
const char* TS_WRITE_API_KEY = "YOUR_THINGSPEAK_WRITE_API_KEY";
const unsigned long TS_COMMAND_CHANNEL_ID = 3453057; // use a separate command channel ID, or 0 to disable
const char* TS_READ_API_KEY = "YOUR_THINGSPEAK_READ_API_KEY";

// -------- PIN MAP --------
const int SDA_PIN=21, SCL_PIN=22;
const int GPS_RX=18, GPS_TX=19;       // ESP32 RX <- GPS TX; ESP32 TX -> GPS RX (optional)
const int DF_RX=26, DF_TX=25;         // ESP32 RX26 <- DFPlayer TX; ESP32 TX25 -> 1k resistor -> DFPlayer RX.
const int DF_BUSY=4;
const int MIC_PIN=34;                 // MAX4466 OUT -> GPIO34 (optional branch to ADS1115 A0 for level only)
const int START_PIN=33, SOS_PIN=27, DONE_PIN=32, LED_PIN=2;

// -------- SETTINGS --------
const uint32_t SAMPLE_RATE=8000, RECORD_SECONDS=3;
const size_t SAMPLE_COUNT=SAMPLE_RATE*RECORD_SECONDS;
const size_t PCM_BYTES=SAMPLE_COUNT*sizeof(int16_t);
const uint32_t SAMPLE_PERIOD_US=1000000UL/SAMPLE_RATE;
const unsigned long SENSOR_MS=250, TELEMETRY_MS=20000, COMMAND_MS=20000;
const unsigned long GPS_UPLOAD_MS=15000; // periodic location update to Parent Portal
const unsigned long WIFI_RETRY_MS=10000, CLOCK_RETRY_MS=60000;

Adafruit_SSD1306 oled(128,64,&Wire,-1);
Adafruit_ADS1115 ads;
Adafruit_MPU6050 mpu;
TinyGPSPlus gps;
HardwareSerial gpsSerial(1), dfSerial(2);
DFRobotDFPlayerMini player;
WiFiClientSecure tsClient;
WebSocketsClient ws;
Preferences saraPrefs;

bool oledOK=false, adsOK=false, mpuOK=false, playerOK=false;
bool wsStarted=false, clockOK=false, recording=false;
float ax=0, ay=0, az=0, gx=0, gy=0, gz=0, tempC=0;
int16_t adsA0=0;
int micPeakToPeak=0;
bool gpsFix=false;
double latitude=0, longitude=0;
uint32_t satellites=0;
unsigned long lastSensor=0,lastTelemetry=0,lastCommand=0,lastWiFi=0,lastClock=0;
unsigned long lastGPSUpload=0;
String lastCommandText="", lastReply="Sara AI ready";
int32_t activeRoutineId=0;
String activeRoutineTitle="";
String activeRoutineRunId="";
String lastPlayedRoutineRunId="";
bool routineCompletionPending=false;
bool routineDoneRequested=false;
bool pendingSOS=false;
String pendingSOSAlertId="";
bool wsAuthenticated=false;
uint16_t lastPlayedTrack=1;
bool offlineStartPending=false;
bool startupWelcomePlayed=false; // Track 1 is reserved for the one-time power-on greeting.
String oledLine1="Sara AI ready", oledLine2="";
int batteryPercent=-1; // Safe default: no battery ADC divider is defined/wired.
unsigned long offlineStartPressedAt=0, offlineTapAt=0;
uint8_t offlineTapCount=0;
int16_t pcm[SAMPLE_COUNT]; // 48 KB; one recording buffer

void renderDisplay() {
 if(!oledOK) return;
 oled.clearDisplay();
 oled.setTextSize(1);
 oled.setTextColor(SSD1306_WHITE);
 oled.setCursor(0,0);
 oled.println("SARA AI");
 oled.print("Battery: ");
 if(batteryPercent >= 0) { oled.print(batteryPercent); oled.println("%"); }
 else oled.println("--%"); // Do not guess battery level or connect LiPo directly to an ADC.
 oled.println("----------------");
 oled.println(oledLine1);
 if(oledLine2.length()) oled.println(oledLine2);
 oled.display();
}
void showMsg(const String& a,const String& b="") {
 oledLine1=a;
 oledLine2=b;
 renderDisplay();
}
void playTrack(uint16_t n) {
 if(!playerOK || n<1 || n>99) return;
 // The welcome greeting is a power-on event, never a recurring command.
 if(n==1 && startupWelcomePlayed) {
   Serial.println("Welcome track suppressed: it already played at startup");
   return;
 }
 if(n==1) startupWelcomePlayed=true;
 // Force the DFPlayer out of loop-all mode before every one-shot playback.
 player.disableLoopAll();
 player.disableLoop();
 player.playMp3Folder(n);
 lastPlayedTrack=n;
 Serial.printf("Playing once: /MP3/%04u.mp3\n",n);
}
void sendEvent(const char* eventName,const char* message="") {
  if(WiFi.status()!=WL_CONNECTED || !wsStarted || !wsAuthenticated) {
    if(!strcmp(eventName,"sos")) {
      pendingSOS=true;
      if(pendingSOSAlertId.length()==0) pendingSOSAlertId=String(DEVICE_ID)+"-"+String((uint32_t)esp_random(),HEX);
      saraPrefs.putBool("pendingSOS",true);
      saraPrefs.putString("pendingSOSId",pendingSOSAlertId);
    }
    Serial.printf("Event queued (WebSocket unavailable): %s\\n",eventName);
    return;
  }
  JsonDocument d;
  d["type"]="device_event";
  d["device_id"]=DEVICE_ID;
  d["event"]=eventName;
  if(message && message[0]) d["message"]=message;
  if(!strcmp(eventName,"sos")) {
    if(pendingSOSAlertId.length()==0) pendingSOSAlertId=String(DEVICE_ID)+"-"+String((uint32_t)esp_random(),HEX);
    d["alert_id"]=pendingSOSAlertId;
  }
  if(gpsFix) {
    d["gps_fix"]=true;
    d["latitude"]=latitude;
    d["longitude"]=longitude;
    d["satellites"]=satellites;
    d["gps_age_ms"]=gps.location.age();
  } else {
    d["gps_fix"]=false;
    d["satellites"]=satellites;
    if(gps.location.isValid()) d["gps_age_ms"]=gps.location.age();
  }
  String out;
  serializeJson(d,out);
  bool ok=ws.sendTXT(out);
  Serial.printf("Event %s: %s\\n",eventName,ok?"sent":"send failed");
  // Keep SOS pending until the backend's sos_ack arrives; a successful socket
  // write alone is not proof that the parent alert was stored.
}

void sendSensorUpdate() {
  if(WiFi.status()!=WL_CONNECTED || !wsStarted || !wsAuthenticated) return;
  JsonDocument d;
  d["type"]="sensor";
  d["device_id"]=DEVICE_ID;
  d["gps_fix"]=gpsFix;
  d["satellites"]=satellites;
  d["gps_age_ms"]=gps.location.isValid()?gps.location.age():-1;
  if(gpsFix) {
    d["latitude"]=latitude;
    d["longitude"]=longitude;
    d["gps_time"]=gps.date.isValid() && gps.time.isValid()
      ? String(gps.date.year())+"-"+String(gps.date.month())+"-"+String(gps.date.day())+"T"+
        String(gps.time.hour())+":"+String(gps.time.minute())+":"+String(gps.time.second())
      : "";
    d["altitude_m"]=gps.altitude.isValid()?gps.altitude.meters():0;
    d["speed_kmph"]=gps.speed.isValid()?gps.speed.kmph():0;
    d["hdop"]=gps.hdop.isValid()?gps.hdop.hdop():0;
  }
  d["mic_peak_to_peak"]=micPeakToPeak;
  d["ads_a0_raw"]=adsA0;
  d["accel_x"]=ax; d["accel_y"]=ay; d["accel_z"]=az;
  d["temperature_c"]=tempC;
  String out;
  serializeJson(d,out);
  if(ws.sendTXT(out)) Serial.printf("Sensor update sent | GPS %s | sats %lu\\n",gpsFix?"FIX":"NO FIX",(unsigned long)satellites);
}

void handleServerText(const String& s) {
  Serial.println("Sara backend: "+s);
  JsonDocument d;
  if(deserializeJson(d,s)) {
    lastReply=s;
    showMsg("Sara:",s.substring(0,80));
    return;
  }

  const char* type=d["type"]|"";
  const char* reply=d["text"]|d["reply"]|"";
  const char* transcript=d["transcript"]|"";
  const char* action=d["action"]|"";
  const char* source=d["source"]|"";
  int track=d["track"]|0;

  if(strlen(transcript)) Serial.printf("Child said: %s\\n",transcript);
  if(strlen(reply)) {
    lastReply=reply;
    showMsg("Sara:",lastReply.substring(0,80));
  }

  bool allowTrackPlayback=true;
  // Each scheduled occurrence has a unique run_id. Persist the last played ID
  // so reconnects/reboots cannot replay the same routine audio.
  if(!strcmp(source,"schedule") || d["routine_id"].is<int>()) {
    int32_t incomingRoutineId=d["routine_id"]|0;
    long incomingRunIdNum=d["run_id"]|0;
    String incomingRunId=String(incomingRunIdNum);
    const char* title=d["routine_title"]|"";
    if(incomingRunId.length() && incomingRunId==lastPlayedRoutineRunId) {
      allowTrackPlayback=false;
      Serial.printf("Duplicate routine ignored; run_id=%s\\n",incomingRunId.c_str());
    } else {
      activeRoutineId=incomingRoutineId;
      activeRoutineRunId=incomingRunId;
      activeRoutineTitle=title;
      if(activeRoutineTitle.length()==0) activeRoutineTitle=reply;
      routineCompletionPending=false;
      routineDoneRequested=false;
      if(incomingRunId.length()) {
        lastPlayedRoutineRunId=incomingRunId;
        saraPrefs.putString("lastRunId",lastPlayedRoutineRunId);
      }
      saraPrefs.putInt("activeId",activeRoutineId);
      saraPrefs.putString("activeRunId",activeRoutineRunId);
      saraPrefs.putString("activeTitle",activeRoutineTitle);
      saraPrefs.putBool("completionPending",false);
      saraPrefs.putBool("doneRequested",false);
      Serial.printf("Routine received: id=%ld run=%s title=%s\\n",(long)activeRoutineId,activeRoutineRunId.c_str(),activeRoutineTitle.c_str());
      showMsg("Routine reminder",activeRoutineTitle.substring(0,20));
    }
    if(incomingRunId.length() && WiFi.status()==WL_CONNECTED && wsStarted && wsAuthenticated) {
      JsonDocument ack; ack["type"]="routine_received"; ack["routine_id"]=incomingRoutineId; ack["run_id"]=incomingRunId.toInt();
      String ackText; serializeJson(ack,ackText); ws.sendTXT(ackText);
    }
  }

  if(!strcmp(action,"display") && strlen(reply)) showMsg(reply);
  if((!strcmp(type,"sara_action") && !strcmp(action,"play_track")) || !strcmp(type,"play_prompt")) {
    if(allowTrackPlayback && track>=1 && track<=99) playTrack(track);
  }

  if(!strcmp(type,"routine_complete_ack")) {
    bool completed=d["completed"]|false;
    String ackRunId=String((long)(d["run_id"]|0));
    if(completed && activeRoutineId>0 && ackRunId==activeRoutineRunId) {
      Serial.printf("Routine completion confirmed by backend: run_id=%s\\n",ackRunId.c_str());
      activeRoutineId=0; activeRoutineRunId=""; activeRoutineTitle="";
      routineCompletionPending=false; routineDoneRequested=false;
      saraPrefs.putInt("activeId",0); saraPrefs.putString("activeRunId","");
      saraPrefs.putString("activeTitle",""); saraPrefs.putBool("completionPending",false);
      saraPrefs.putBool("doneRequested",false);
      showMsg("Routine completed","Waiting for next task");
    } else if(!completed) {
      Serial.println("Backend rejected routine completion; active routine retained");
      showMsg("Completion pending","Check connection");
    }
  }

  if(!strcmp(type,"sos_ack")) {
    showMsg("SOS sent","Parent notified");
    pendingSOS=false;
    pendingSOSAlertId="";
    saraPrefs.putBool("pendingSOS",false);
    saraPrefs.putString("pendingSOSId","");
  }
}

void wsEvent(WStype_t t,uint8_t* p,size_t n) {
 if(t==WStype_CONNECTED) {
  Serial.println("Render WS connected; authenticating device...");
  JsonDocument auth; auth["type"]="device_auth"; auth["device_id"]=DEVICE_ID; auth["token"]=DEVICE_AUTH_TOKEN;
  String out; serializeJson(auth,out); ws.sendTXT(out);
  Serial.println("Device authentication frame sent");
  wsAuthenticated=true; // ordered after the auth frame on this socket
  if(pendingSOS) {
    delay(100);
    sendEvent("sos","SOS button pressed (queued until network returned)");
  }
  if(routineDoneRequested) {
    routineCompletionPending=false;
    saraPrefs.putBool("completionPending",false);
    delay(100);
    sendRoutineCompletion();
  }
 }
 else if(t==WStype_DISCONNECTED) {
  wsAuthenticated=false;
  Serial.println("Render WS disconnected");
 }
 else if(t==WStype_ERROR) {
  wsAuthenticated=false;
  Serial.println("Render WS error");
 }
 else if(t==WStype_TEXT) { String s; s.reserve(n+1); for(size_t i=0;i<n;i++) s+=(char)p[i]; handleServerText(s); }

}
void startWS() {
 if(wsStarted || WiFi.status()!=WL_CONNECTED) return;
 ws.beginSSL(RENDER_HOST,RENDER_PORT,RENDER_WS_PATH); ws.onEvent(wsEvent);
 ws.setReconnectInterval(5000); ws.enableHeartbeat(15000,3000,2); wsStarted=true;
}
void connectWiFi() {
 if(!strcmp(WIFI_SSID,"YOUR_WIFI_NAME")) { Serial.println("Set Wi-Fi credentials first"); return; }
 WiFi.mode(WIFI_STA); WiFi.begin(WIFI_SSID,WIFI_PASSWORD);
 Serial.print("Connecting Wi-Fi"); unsigned long st=millis();
 while(WiFi.status()!=WL_CONNECTED && millis()-st<15000) { delay(300); Serial.print('.'); }
 Serial.println();
 if(WiFi.status()==WL_CONNECTED) {
  Serial.print("IP: "); Serial.println(WiFi.localIP()); digitalWrite(LED_PIN,HIGH);
  tsClient.setInsecure(); startWS(); lastClock=0;
 } else { Serial.println("Wi-Fi offline"); digitalWrite(LED_PIN,LOW); }
}

// NTP uses UTC+05:30 (IST), no DST. No RTC: full power loss requires resync.
void syncClock() {
 if(WiFi.status()!=WL_CONNECTED) return;
 configTime(19800,0,"pool.ntp.org","time.google.com","time.nist.gov"); lastClock=millis();
 struct tm ti; Serial.print("Syncing IST clock");
 for(int i=0;i<15;i++) { if(getLocalTime(&ti,500)) { clockOK=true; Serial.printf("\nIST %02d:%02d:%02d\n",ti.tm_hour,ti.tm_min,ti.tm_sec); return; } Serial.print('.'); }
 clockOK=false; Serial.println("\nNTP not ready; schedule paused");
}
// Parent schedules are created in the Parent Portal and fired by the backend.
// The backend sends each due routine through this authenticated WebSocket.
// This avoids duplicate hardcoded local routines on the wearable.

void readSensors() {
  // Always drain GPS UART frequently; TinyGPSPlus updates only from incoming NMEA bytes.
  while(gpsSerial.available()) gps.encode(gpsSerial.read());

  gpsFix=gps.location.isValid() && gps.location.age()<5000;
  if(gpsFix) {
    latitude=gps.location.lat();
    longitude=gps.location.lng();
  }
  if(gps.satellites.isValid()) satellites=gps.satellites.value();

  if(mpuOK) {
    sensors_event_t a,g,t;
    mpu.getEvent(&a,&g,&t);
    ax=a.acceleration.x; ay=a.acceleration.y; az=a.acceleration.z;
    gx=g.gyro.x; gy=g.gyro.y; gz=g.gyro.z; tempC=t.temperature;
  }
  if(adsOK) adsA0=ads.readADC_SingleEnded(0);

  // MAX4466 speech capture is sampled from GPIO34. ADS1115 A0 is for slow level monitoring only.
  int lo=4095,hi=0;
  for(int i=0;i<80;i++) {
    int v=analogRead(MIC_PIN);
    if(v<lo) lo=v;
    if(v>hi) hi=v;
    delayMicroseconds(120);
  }
  micPeakToPeak=hi-lo;
}

void refreshDisplay() {
  // OLED is intentionally limited to Sara's current response/status and battery.
  // GPS, MPU6050, ADS1115 and microphone telemetry belong on the parent dashboard.
  renderDisplay();
}

void sendTelemetry() {
 if(WiFi.status()!=WL_CONNECTED || TS_TELEMETRY_CHANNEL_ID==0 ||
    !strcmp(TS_WRITE_API_KEY,"YOUR_THINGSPEAK_WRITE_API_KEY")) return;
 ThingSpeak.setField(1,gpsFix?(float)latitude:0.0f); ThingSpeak.setField(2,gpsFix?(float)longitude:0.0f);
 ThingSpeak.setField(3,(long)satellites); ThingSpeak.setField(4,ax); ThingSpeak.setField(5,ay);
 ThingSpeak.setField(6,az); ThingSpeak.setField(7,gx); ThingSpeak.setField(8,tempC);
 int r=ThingSpeak.writeFields(TS_TELEMETRY_CHANNEL_ID,TS_WRITE_API_KEY); Serial.printf("ThingSpeak write: %d\n",r);
}
void pollCommands() {
 if(WiFi.status()!=WL_CONNECTED || TS_COMMAND_CHANNEL_ID==0 ||
    !strcmp(TS_READ_API_KEY,"YOUR_THINGSPEAK_READ_API_KEY")) return;
 String c=ThingSpeak.readStringField(TS_COMMAND_CHANNEL_ID,1,TS_READ_API_KEY); c.trim();
 if(!c.length() || c==lastCommandText) return; lastCommandText=c;
 if(c=="PLAY_WELCOME") playTrack(1); else if(c=="PLAY_ENCOURAGEMENT") playTrack(2);
 else if(c=="PLAY_REMINDER") playTrack(3); else if(c=="PLAY_SOS") playTrack(32);
 else if(c=="PLAY_WATER") playTrack(5); else if(c=="PLAY_STUDY") playTrack(6);
 sendEvent("thingspeak_command",c.c_str());
}

// Create standard 44-byte PCM WAV header (mono, signed 16-bit little-endian).
void makeWavHeader(uint8_t* h,uint32_t dataBytes) {
 memcpy(h,"RIFF",4); uint32_t riff=dataBytes+36; memcpy(h+4,&riff,4); memcpy(h+8,"WAVE",4);
 memcpy(h+12,"fmt ",4); uint32_t fmt=16; memcpy(h+16,&fmt,4); uint16_t format=1,channels=1,bits=16;
 uint32_t rate=SAMPLE_RATE,byteRate=SAMPLE_RATE*2; uint16_t align=2;
 memcpy(h+20,&format,2); memcpy(h+22,&channels,2); memcpy(h+24,&rate,4); memcpy(h+28,&byteRate,4);
 memcpy(h+32,&align,2); memcpy(h+34,&bits,2); memcpy(h+36,"data",4); memcpy(h+40,&dataBytes,4);
}
bool recordMic() {
 if(recording) return false; recording=true; showMsg("Listening...","Speak now"); Serial.println("Recording 3 seconds...");
 uint32_t sum=0; for(int i=0;i<256;i++) { sum+=analogRead(MIC_PIN); delayMicroseconds(150); }
 int dc=sum/256; uint32_t next=micros(); int32_t peak=0;
 for(size_t i=0;i<SAMPLE_COUNT;i++) {
  while((int32_t)(micros()-next)<0) delayMicroseconds(10);
  int32_t v=(analogRead(MIC_PIN)-dc)*12; if(v>30000)v=30000; if(v< -30000)v=-30000;
  pcm[i]=(int16_t)v; int32_t m=abs(v); if(m>peak)peak=m; next+=SAMPLE_PERIOD_US;
 }
 recording=false; Serial.printf("Audio captured: DC=%d peak=%ld samples=%u\n",dc,(long)peak,(unsigned)SAMPLE_COUNT);
 return true;
}
bool uploadMicWav() {
 if(WiFi.status()!=WL_CONNECTED || !wsStarted) { showMsg("Voice captured","Waiting for Wi-Fi"); return false; }
 size_t total=44+PCM_BYTES; uint8_t* wav=(uint8_t*)malloc(total);
 if(!wav) { showMsg("Upload failed","Low memory"); Serial.println("WAV malloc failed"); return false; }
 makeWavHeader(wav,PCM_BYTES); memcpy(wav+44,pcm,PCM_BYTES);
 showMsg("Sending voice...","To Sara AI");
 bool ok=ws.sendBIN(wav,total);
 Serial.printf("Voice WebSocket upload: %s (%u bytes)\n",ok?"sent":"failed",(unsigned)total);
 free(wav);
 if(!ok) showMsg("Voice send failed","Check connection");
 return ok;
}
void captureAndUpload() {
 if(recordMic()) uploadMicWav();
}

void sendRoutineCompletion() {
  if(activeRoutineId<=0 || activeRoutineRunId.length()==0) {
    Serial.println("DONE ignored: no active scheduled routine");
    showMsg("No active routine","Wait for reminder");
    return;
  }
  if(routineCompletionPending) {
    Serial.println("DONE already sent; waiting for backend acknowledgement");
    return;
  }
  routineDoneRequested=true;
  saraPrefs.putBool("doneRequested",true);
  if(WiFi.status()!=WL_CONNECTED || !wsStarted || !wsAuthenticated) {
    Serial.println("DONE saved locally; will send when WebSocket reconnects");
    showMsg("Completion saved","Waiting for network");
    return;
  }
  JsonDocument d;
  d["type"]="routine_complete";
  d["device_id"]=DEVICE_ID;
  d["routine_id"]=activeRoutineId;
  d["run_id"]=activeRoutineRunId.toInt();
  d["message"]="Child pressed DONE";
  String out;
  serializeJson(d,out);
  bool ok=ws.sendTXT(out);
  if(ok) {
    routineCompletionPending=true;
    saraPrefs.putBool("completionPending",true);
    Serial.printf("Routine completion sent: routine=%ld run=%s\\n",(long)activeRoutineId,activeRoutineRunId.c_str());
    showMsg("Task completed","Waiting for next routine");
  } else {
    Serial.println("Could not send DONE; will retry after reconnect");
    showMsg("Completion saved","Will retry online");
  }
}


void buttons() {
  static bool prevStart=HIGH,prevSOS=HIGH,prevDone=HIGH;
  static unsigned long lastStart=0,lastSOS=0,lastDone=0;
  bool s=digitalRead(START_PIN);
  bool x=digitalRead(SOS_PIN);
  bool d=digitalRead(DONE_PIN);

  // START is push-to-talk while online. Offline, the same button provides
  // local MP3 shortcuts because the MAX4466 has no standalone speech decoder.
  // Track 1 is reserved for the one-time startup welcome and is never a shortcut.
  bool onlineVoice=(WiFi.status()==WL_CONNECTED && wsStarted && wsAuthenticated);
  if(prevStart==HIGH && s==LOW && millis()-lastStart>350) {
    lastStart=millis();
    if(onlineVoice) {
      Serial.println("START: voice capture");
      sendEvent("start","Child pressed START");
      captureAndUpload();
    } else {
      offlineStartPending=true;
      offlineStartPressedAt=millis();
      Serial.println("Offline START shortcut: waiting for tap pattern");
    }
  }
  if(prevStart==LOW && s==HIGH && offlineStartPending) {
    unsigned long held=millis()-offlineStartPressedAt;
    offlineStartPending=false;
    if(held>=1000) {
      uint16_t repeatTrack=(lastPlayedTrack==32 || lastPlayedTrack==0 || lastPlayedTrack==1)?5:lastPlayedTrack;
      showMsg("Offline shortcut","Repeat last sound");
      playTrack(repeatTrack);
      offlineTapCount=0;
      Serial.printf("Offline shortcut: repeat track %u\\n",repeatTrack);
    } else {
      offlineTapCount++;
      offlineTapAt=millis();
    }
  }
  if(offlineTapCount>0 && millis()-offlineTapAt>650) {
    uint16_t localTrack=offlineTapCount==1?5:(offlineTapCount==2?6:(offlineTapCount==3?7:8));
    const char* localLabel=offlineTapCount==1?"Water time":(offlineTapCount==2?"Study time":(offlineTapCount==3?"Encouragement":"Try again"));
    showMsg("Offline shortcut",localLabel);
    playTrack(localTrack);
    Serial.printf("Offline shortcut: %s (track %u)\\n",localLabel,localTrack);
    offlineTapCount=0;
  }
  if(prevSOS==HIGH && x==LOW && millis()-lastSOS>500) {
    lastSOS=millis();
    showMsg("SOS ACTIVATED","Sending parent alert");
    playTrack(32);  // Plays /MP3/0032.mp3
    sendEvent("sos","SOS button pressed");
  }
  if(prevDone==HIGH && d==LOW && millis()-lastDone>500) {
    lastDone=millis();
    if(activeRoutineId>0 && !routineDoneRequested) {
      showMsg("Routine completed","Sending to parent");
      sendRoutineCompletion();
    } else if(activeRoutineId<=0) {
      showMsg("No active routine","Wait for reminder");
      Serial.println("DONE pressed: no active routine; no audio played");
    } else {
      Serial.println("DONE already pressed for this routine; waiting for next routine");
    }
  }

  prevStart=s;
  prevSOS=x;
  prevDone=d;
}

void setup() {
 Serial.begin(115200); delay(500); Serial.println("\n=== SARA AI V3 COMPANION FIRMWARE ===");
 if(!strcmp(DEVICE_AUTH_TOKEN,"PASTE_DEVICE_AUTH_TOKEN_FROM_RENDER")) Serial.println("WARNING: Set DEVICE_AUTH_TOKEN to match Render environment");
 saraPrefs.begin("sara",false);
  activeRoutineId=saraPrefs.getInt("activeId",0);
  activeRoutineRunId=saraPrefs.getString("activeRunId","");
  activeRoutineTitle=saraPrefs.getString("activeTitle","");
  lastPlayedRoutineRunId=saraPrefs.getString("lastRunId","");
  routineCompletionPending=saraPrefs.getBool("completionPending",false);
  routineDoneRequested=saraPrefs.getBool("doneRequested",false);
  pendingSOS=saraPrefs.getBool("pendingSOS",false);
  pendingSOSAlertId=saraPrefs.getString("pendingSOSId","");
  if(activeRoutineId>0) Serial.printf("Restored active routine id=%ld run=%s\\n",(long)activeRoutineId,activeRoutineRunId.c_str());
  pinMode(LED_PIN,OUTPUT); digitalWrite(LED_PIN,LOW);
 pinMode(START_PIN,INPUT_PULLUP); pinMode(SOS_PIN,INPUT_PULLUP); pinMode(DONE_PIN,INPUT_PULLUP); pinMode(DF_BUSY,INPUT_PULLUP);
 analogReadResolution(12); analogSetPinAttenuation(MIC_PIN,ADC_11db); Wire.begin(SDA_PIN,SCL_PIN);
 oledOK=oled.begin(SSD1306_SWITCHCAPVCC,0x3C); if(oledOK) showMsg("Starting...");
 adsOK=ads.begin(0x48); Serial.println(adsOK?"ADS1115 OK":"ADS1115 missing");
 mpuOK=mpu.begin(0x68); if(mpuOK) { mpu.setAccelerometerRange(MPU6050_RANGE_8_G); mpu.setGyroRange(MPU6050_RANGE_500_DEG); mpu.setFilterBandwidth(MPU6050_BAND_21_HZ); }
 Serial.println(mpuOK?"MPU6050 OK":"MPU6050 missing");
 gpsSerial.begin(9600,SERIAL_8N1,GPS_RX,GPS_TX);
 dfSerial.begin(9600,SERIAL_8N1,DF_RX,DF_TX);
 Serial.printf("GPS UART: RX=%d TX=%d at 9600 baud\\n",GPS_RX,GPS_TX);
 Serial.printf("DFPlayer UART: RX=%d TX=%d at 9600 baud\\n",DF_RX,DF_TX);
 delay(800);
 playerOK=player.begin(dfSerial,true,true); if(playerOK) {
   player.volume(22);
   player.disableLoopAll();
   player.disableLoop();
   Serial.println("DFPlayer ready; all loop modes disabled");
   playTrack(1); // One welcome greeting per power-on only.
 } else Serial.println("DFPlayer not detected");
 tsClient.setInsecure(); ThingSpeak.begin(tsClient); connectWiFi(); if(WiFi.status()==WL_CONNECTED) syncClock();
 showMsg("Sara AI ready",clockOK?"IST clock ready":"Waiting for NTP");
}
void loop() {
 if(wsStarted) ws.loop();
 if(WiFi.status()!=WL_CONNECTED && millis()-lastWiFi>=WIFI_RETRY_MS) { lastWiFi=millis(); connectWiFi(); }
 if(WiFi.status()==WL_CONNECTED && (!clockOK || millis()-lastClock>=CLOCK_RETRY_MS)) syncClock();
 buttons();
 if(millis()-lastSensor>=SENSOR_MS) { lastSensor=millis(); readSensors(); }
 if(millis()-lastTelemetry>=TELEMETRY_MS) { lastTelemetry=millis(); sendTelemetry(); }
 if(millis()-lastCommand>=COMMAND_MS) { lastCommand=millis(); pollCommands(); }
 if(millis()-lastGPSUpload>=GPS_UPLOAD_MS) {
   lastGPSUpload=millis();
   sendSensorUpdate();
 }
 static unsigned long lastDisplay=0; if(millis()-lastDisplay>=1000) { lastDisplay=millis(); refreshDisplay(); }
 delay(2);
}
