/*
 SARA AI V3 - PHASE 3 FIRMWARE        Board: ESP32 Dev Module | Device: ESP32_001

 What this build does (see SARA_AI_V3_PHASE3_INTEGRATION.md for the protocol):
  - Credentials live in secrets.h (copy secrets.h.example). Nothing secret is in this file.
  - Waits for a real backend "auth_ack" before treating the WebSocket as authenticated.
  - Backend pushes "schedule_sync"; the wearable caches the routine timetable in flash and
    runs it locally (offline) once the clock is trusted (NTP, backend time, or GPS time).
  - Every routine occurrence = (routine_id, scheduled_date). Online runs also carry a backend run_id.
  - Each occurrence plays its MP3 at most TWICE: immediately, then once 5 minutes later if
    DONE has not been pressed. Then it stops.
  - After each reminder finishes playing, SARA opens one 3-second listening window (online only).
  - DONE (GPIO32) completes the exact active occurrence. It is queued durably and removed from the
    queue only after the backend acknowledges it. Repeated presses are ignored.
  - SOS (GPIO27) plays /MP3/0032.mp3 immediately, then queues a durable event with the latest GPS
    fix. It is retried until acknowledged. Event IDs make replays duplicate-safe on the backend.
  - OLED shows only child-facing text. GPS, sensors, IDs and Wi-Fi state go to the backend only.
  - No START button / GPIO33. No battery percentage.

 Known limits: no RTC. After a full power loss with no Wi-Fi AND no GPS time, local scheduling stays
 paused until a time source returns. Routines that were due while powered off are not replayed.
 If a new routine starts while another is still active, the new one takes over.
 MAX4466 is an analog mic (no on-device speech recognition). DFPlayer plays SD-card MP3s only.
*/
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <ThingSpeak.h>
#include <WebSocketsClient.h>
#include <ArduinoJson.h>
#include <Wire.h>
#include <time.h>
#include <sys/time.h>
#include <Preferences.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
#include <Adafruit_ADS1X15.h>
#include <Adafruit_MPU6050.h>
#include <Adafruit_Sensor.h>
#include <TinyGPSPlus.h>
#include <DFRobotDFPlayerMini.h>
#include "secrets.h"

// ---------------- CONFIG ----------------
const char* DEVICE_ID = "ESP32_001";
const uint16_t RENDER_PORT = 443;

// ---------------- PINS (preserved agreed map; GPIO33/START removed) ----------------
const int SDA_PIN=21, SCL_PIN=22;
const int GPS_RX=18, GPS_TX=19;   // ESP32 RX <- GPS TX, ESP32 TX -> GPS RX
const int DF_RX=26, DF_TX=25;     // ESP32 RX(26) <- DFPlayer TX ; ESP32 TX(25) -> 1k -> DFPlayer RX
const int DF_BUSY=4;              // LOW while DFPlayer is playing
const int MIC_PIN=34;
const int SOS_PIN=27, DONE_PIN=32, LED_PIN=2;
const int SOS_TRACK=32;

// ---------------- TIMING ----------------
const uint32_t SAMPLE_RATE=8000, RECORD_SECONDS=3;
const size_t SAMPLE_COUNT=SAMPLE_RATE*RECORD_SECONDS;
const size_t PCM_BYTES=SAMPLE_COUNT*sizeof(int16_t);
const uint32_t SAMPLE_PERIOD_US=1000000UL/SAMPLE_RATE;
const unsigned long SENSOR_MS=250, GPS_UPLOAD_MS=15000, TELEMETRY_MS=20000, COMMAND_MS=20000;
const unsigned long WIFI_RETRY_MS=10000;
const uint32_t SECOND_PLAY_DELAY_S=300;    // second (final) reminder after 5 minutes
const uint32_t ACTIVE_WINDOW_S=3600;       // occurrence expires 60 minutes after it starts
const uint32_t SECOND_PLAY_MAX_LATE_S=1800;
const size_t MAX_QUEUE=12, MAX_ROUTINES=24;

Adafruit_SSD1306 oled(128,64,&Wire,-1);
Adafruit_ADS1115 ads;
Adafruit_MPU6050 mpu;
TinyGPSPlus gps;
HardwareSerial gpsSerial(1), dfSerial(2);
DFRobotDFPlayerMini player;
WiFiClientSecure tsClient;
WebSocketsClient ws;
Preferences prefs;

bool oledOK=false, adsOK=false, mpuOK=false, playerOK=false;
bool wsStarted=false, wsAuthenticated=false, recording=false, wifiWasUp=false;
bool clockTrusted=false, ntpRequested=false;
unsigned long lastNtpMs=0;
float ax=0,ay=0,az=0,gx=0,gy=0,gz=0,tempC=0;
int16_t adsA0=0; int micPeakToPeak=0;
bool gpsFix=false; double latitude=0, longitude=0; uint32_t satellites=0;
unsigned long lastSensor=0,lastTelemetry=0,lastCommand=0,lastWiFi=0,lastGPSUpload=0,lastDisplay=0,lastFlush=0;
unsigned long uiHoldUntil=0;
String lastCommandText="", lastReply="Hello! I am Sara";
char wsPath[48];
uint32_t bootSalt=0;
int16_t pcm[SAMPLE_COUNT];

// Active routine occurrence (persisted)
int32_t aRid=0; String aDate="", aTitle=""; int32_t aRun=0; int aTrack=2;
uint8_t aPlays=0; uint32_t aSecondAt=0, aStart=0; bool aDone=false;
unsigned long aSecondMs=0;
String playedKeys="";            // "rid:YYYY-MM-DD;" list of occurrences already started on this device

// Cached schedule
int sId[MAX_ROUTINES]; uint8_t sH[MAX_ROUTINES], sM[MAX_ROUTINES], sMask[MAX_ROUTINES], sTrack[MAX_ROUTINES];
char sName[MAX_ROUTINES][21], sPrompt[MAX_ROUTINES][61]; int sCount=0;

// Listening window + event queue state
bool listenPending=false; unsigned long listenReadyAt=0, listenTimeoutAt=0;
String inflightId=""; unsigned long inflightAt=0;
unsigned long lastSchedCheck=0;

// ---------------- DISPLAY (child-facing only) ----------------
String lastSig="";
void showMsg(const String& a,const String& b="",unsigned long holdMs=8000) {
  uiHoldUntil=millis()+holdMs;
  String sig=a+"|"+b; if(sig==lastSig) return; lastSig=sig;   // avoid redraw flicker
  if(!oledOK) return;
  oled.clearDisplay(); oled.setTextSize(1); oled.setTextColor(SSD1306_WHITE);
  oled.setCursor(0,0); oled.println("SARA AI"); oled.println("---------------------");
  oled.println(a); if(b.length()) oled.println(b); oled.display();
}
void refreshDisplay() {
  if(millis()<uiHoldUntil || recording) return;
  if(aRid>0 && !aDone) showMsg("Task time!",aTitle.substring(0,40),1500);
  else showMsg("Sara is ready",lastReply.substring(0,80),1500);
}

// ---------------- CLOCK ----------------
bool localNow(struct tm& t) { if(!clockTrusted) return false; time_t n=time(nullptr); localtime_r(&n,&t); return true; }
String todayStr() { struct tm t; if(!localNow(t)) return ""; char b[12]; strftime(b,sizeof b,"%Y-%m-%d",&t); return String(b); }
void setClockEpoch(time_t e) { struct timeval tv={e,0}; settimeofday(&tv,nullptr); clockTrusted=true; }
int64_t daysFromCivil(int y,int m,int d) {
  y-=(m<=2); int era=(y>=0?y:y-399)/400; int yoe=y-era*400;
  int doy=(153*(m+(m>2?-3:9))+2)/5+d-1; int doe=yoe*365+yoe/4-yoe/100+doy;
  return (int64_t)era*146097+doe-719468;
}
void clockTick() {
  if(WiFi.status()==WL_CONNECTED) {
    if(!ntpRequested || (clockTrusted && millis()-lastNtpMs>6UL*3600UL*1000UL)) {
      configTzTime("IST-5:30","pool.ntp.org","time.google.com","time.nist.gov");
      ntpRequested=true; lastNtpMs=millis();
    }
    if(!clockTrusted && time(nullptr)>1700000000) { clockTrusted=true; Serial.println("Clock trusted (NTP)"); }
  }
  // GPS time as an offline clock source
  if(!clockTrusted && gps.date.isValid() && gps.time.isValid() && gps.date.year()>=2024 && gps.time.age()<2000) {
    int64_t days=daysFromCivil(gps.date.year(),gps.date.month(),gps.date.day());
    setClockEpoch((time_t)(days*86400+gps.time.hour()*3600+gps.time.minute()*60+gps.time.second()));
    Serial.println("Clock trusted (GPS)");
  }
}

// ---------------- AUDIO ----------------
void playTrack(uint16_t n) {
  if(playerOK && n>=1 && n<=99) { player.playMp3Folder(n); Serial.printf("Playing /MP3/%04u.mp3\n",n); }
}
bool dfBusy() { return playerOK && digitalRead(DF_BUSY)==LOW; }

// ---------------- PERSISTENCE ----------------
void saveActive() {
  prefs.putInt("aRid",aRid); prefs.putString("aDate",aDate); prefs.putInt("aRun",aRun);
  prefs.putString("aTitle",aTitle); prefs.putInt("aTrack",aTrack); prefs.putUChar("aPlays",aPlays);
  prefs.putUInt("aSecond",aSecondAt); prefs.putUInt("aStart",aStart); prefs.putBool("aDone",aDone);
}
void clearActive() {
  aRid=0; aDate=""; aTitle=""; aRun=0; aPlays=0; aSecondAt=0; aSecondMs=0; aStart=0; aDone=false; listenPending=false;
  saveActive();
}
bool hasKey(int32_t rid,const String& date) { return playedKeys.indexOf(String(rid)+":"+date+";")>=0; }
void addKey(int32_t rid,const String& date) {
  playedKeys+=String(rid)+":"+date+";";
  while(playedKeys.length()>300) { int i=playedKeys.indexOf(';'); if(i<0) break; playedKeys=playedKeys.substring(i+1); }
  prefs.putString("pk",playedKeys);
}

// ---------------- SCHEDULE CACHE ----------------
void parseSchedule(const String& json) {
  sCount=0; JsonDocument d;
  if(deserializeJson(d,json)) return;
  for(JsonObject r: d.as<JsonArray>()) {
    if(sCount>=(int)MAX_ROUTINES) break;
    const char* t=r["t"]|"00:00"; int h=0,m=0; if(sscanf(t,"%d:%d",&h,&m)!=2) continue;
    sId[sCount]=r["id"]|0; sH[sCount]=h; sM[sCount]=m; sMask[sCount]=r["m"]|0; sTrack[sCount]=r["k"]|2;
    strlcpy(sName[sCount],r["n"]|"Routine",sizeof sName[0]); strlcpy(sPrompt[sCount],r["p"]|"",sizeof sPrompt[0]);
    if(sId[sCount]>0) sCount++;
  }
  Serial.printf("Schedule cache: %d routines\n",sCount);
}
void saveSchedule(JsonArray routines) {
  String out; serializeJson(routines,out);
  if(out.length()>3800) {   // drop prompts if too large for one NVS string
    JsonDocument s; JsonArray a=s.to<JsonArray>();
    for(JsonObject r: routines) { JsonObject o=a.add<JsonObject>(); o["id"]=r["id"]; o["t"]=r["t"]; o["m"]=r["m"]; o["k"]=r["k"]; o["n"]=r["n"]; }
    out=""; serializeJson(a,out);
  }
  prefs.putString("sched",out); parseSchedule(out);
}

// ---------------- DURABLE EVENT QUEUE (DONE / SOS) ----------------
void loadQueue(JsonDocument& q) {
  if(deserializeJson(q,prefs.getString("evq","[]")) || !q.is<JsonArray>()) q.to<JsonArray>();
}
void storeQueue(JsonDocument& q) { String s; serializeJson(q,s); prefs.putString("evq",s); }
String newEventId() {
  uint32_t seq=prefs.getUInt("evseq",0)+1; prefs.putUInt("evseq",seq);
  return String(DEVICE_ID)+"-"+String(bootSalt,HEX)+"-"+String(seq);
}
void queueAdd(const char* kind,int32_t rid,const String& date,int32_t run) {
  JsonDocument q; loadQueue(q); JsonArray a=q.as<JsonArray>();
  while(a.size()>=MAX_QUEUE) {   // never evict SOS before DONE
    int idx=0; for(size_t i=0;i<a.size();i++) if(!strcmp(a[i]["k"]|"","done")) { idx=i; break; }
    a.remove(idx);
  }
  JsonObject o=a.add<JsonObject>();
  o["i"]=newEventId(); o["k"]=kind; o["r"]=rid; o["d"]=date; o["u"]=run;
  o["o"]=!wsAuthenticated;                       // created while offline
  o["f"]=gpsFix; if(gpsFix) { o["la"]=latitude; o["lo"]=longitude; }
  o["s"]=satellites; o["age"]=gps.location.isValid()?(long)gps.location.age():-1;
  storeQueue(q);
}
void queueRemove(const String& id) {
  JsonDocument q; loadQueue(q); JsonArray a=q.as<JsonArray>();
  for(size_t i=0;i<a.size();i++) if(id==(const char*)(a[i]["i"]|"")) { a.remove(i); break; }
  storeQueue(q);
  if(inflightId==id) inflightId="";
}
void flushQueue() {
  if(!wsAuthenticated) return;
  if(inflightId.length() && millis()-inflightAt<8000) return;   // waiting for ack
  JsonDocument q; loadQueue(q); JsonArray a=q.as<JsonArray>();
  if(a.size()==0) { inflightId=""; return; }
  JsonObject e=a[0].as<JsonObject>(); String id=e["i"]|""; const char* kind=e["k"]|"";
  JsonDocument d; d["device_id"]=DEVICE_ID;
  if(!strcmp(kind,"sos")) {
    d["type"]="device_event"; d["event"]="sos"; d["alert_id"]=id;
    d["message"]=(bool)e["o"]?"SOS button pressed (sent after reconnect)":"SOS button pressed";
    d["gps_fix"]=(bool)e["f"]; d["satellites"]=e["s"];
    if((bool)e["f"]) { d["latitude"]=e["la"]; d["longitude"]=e["lo"]; d["gps_age_ms"]=e["age"]; }
  } else {
    d["type"]="routine_complete"; d["event_id"]=id; d["routine_id"]=e["r"];
    d["run_id"]=e["u"]; d["scheduled_date"]=e["d"]; d["offline"]=(bool)e["o"];
    d["message"]="Child pressed DONE";
  }
  String out; serializeJson(d,out);
  if(ws.sendTXT(out)) { inflightId=id; inflightAt=millis(); Serial.printf("Queued %s sent: %s\n",kind,id.c_str()); }
}

// ---------------- ROUTINE OCCURRENCES ----------------
void reportPlay(int plays,bool local) {
  if(!wsAuthenticated || aRid<=0) return;
  JsonDocument d; d["type"]="routine_played"; d["device_id"]=DEVICE_ID; d["routine_id"]=aRid;
  d["scheduled_date"]=aDate; d["plays"]=plays; d["local"]=local;
  String out; serializeJson(d,out); ws.sendTXT(out);
}
void playReminder() {                       // hard cap: two plays per occurrence
  if(aPlays<1 || aPlays>2) return;
  playTrack(aTrack); listenPending=true; listenReadyAt=millis()+800; listenTimeoutAt=millis()+45000;
}
void startOccurrence(int32_t rid,const String& date,int32_t run,const String& title,const String& prompt,int track,bool local) {
  aRid=rid; aDate=date; aRun=run; aTitle=title.length()?title:prompt; aTrack=(track>=1&&track<=99)?track:2;
  aPlays=1; aDone=false; aStart=(uint32_t)time(nullptr);
  aSecondAt=clockTrusted?aStart+SECOND_PLAY_DELAY_S:0; aSecondMs=millis()+SECOND_PLAY_DELAY_S*1000UL;
  addKey(rid,date); saveActive();
  showMsg("Reminder:",(prompt.length()?prompt:aTitle).substring(0,60),15000);
  Serial.printf("Occurrence started: routine=%ld date=%s local=%d\n",(long)rid,date.c_str(),local);
  playReminder(); reportPlay(1,local);
}
void tickReminder() {
  if(aRid<=0) return;
  if(aDone) return;                                              // waiting for backend ack only
  if(clockTrusted && aStart && (uint32_t)time(nullptr)>aStart+ACTIVE_WINDOW_S) {  // expired
    Serial.println("Occurrence expired"); clearActive(); return;
  }
  if(aPlays!=1) return;
  bool due=false;
  if(clockTrusted && aSecondAt) {
    uint32_t n=(uint32_t)time(nullptr);
    if(n>=aSecondAt) { due=true; if(n>aSecondAt+SECOND_PLAY_MAX_LATE_S) { aPlays=2; aSecondAt=0; saveActive(); due=false; } }
  } else if(aSecondMs && (int32_t)(millis()-aSecondMs)>=0) due=true;
  if(due && !dfBusy() && !recording) {
    aPlays=2; aSecondAt=0; aSecondMs=0; saveActive();             // second and FINAL play
    showMsg("Reminder:",aTitle.substring(0,60),15000);
    playReminder(); reportPlay(2,!wsAuthenticated);
  }
}
void tickLocalScheduler() {
  if(!clockTrusted || sCount==0 || millis()-lastSchedCheck<1000) return;
  lastSchedCheck=millis();
  if(wsAuthenticated) return;            // online: the backend fires routines
  struct tm t; if(!localNow(t)) return;
  int dow=(t.tm_wday+6)%7;               // backend: 0=Monday ... 6=Sunday
  String today=todayStr();
  for(int i=0;i<sCount;i++) {
    if(sH[i]!=t.tm_hour || sM[i]!=t.tm_min || !((sMask[i]>>dow)&1)) continue;
    if(hasKey(sId[i],today)) continue;
    startOccurrence(sId[i],today,0,String(sName[i]),String(sPrompt[i]),sTrack[i],true);
    break;                               // one occurrence per second tick
  }
}
void tickListening() {
  if(!listenPending || recording || millis()<listenReadyAt) return;
  if(dfBusy() && millis()<listenTimeoutAt) return;
  listenPending=false;
  if(wsAuthenticated) captureAndUpload();
  else showMsg("Offline mode","Press DONE when finished");
}
void onReminder(JsonDocument& d) {
  int32_t rid=d["routine_id"]|0, run=d["run_id"]|0; String date=d["scheduled_date"]|"";
  String title=d["routine_title"]|"", prompt=d["text"]|""; int track=d["track"]|0;
  if(rid>0 && run>0) {                    // acknowledge receipt (backend marks run delivered)
    JsonDocument a; a["type"]="routine_received"; a["routine_id"]=rid; a["run_id"]=run;
    String o; serializeJson(a,o); ws.sendTXT(o);
  }
  if(rid<=0) return;
  String today=todayStr();
  if(date.length()<10) date=today;
  if(today.length() && date!=today) { Serial.println("Stale reminder ignored"); return; }
  if(hasKey(rid,date)) {                  // already started (e.g. offline) - never replay
    if(aRid==rid && aDate==date && aRun==0) { aRun=run; saveActive(); }
    Serial.println("Duplicate occurrence ignored"); return;
  }
  startOccurrence(rid,date,run,title,prompt,track,false);
}

// ---------------- VOICE ----------------
void makeWavHeader(uint8_t* h,uint32_t dataBytes) {
  memcpy(h,"RIFF",4); uint32_t riff=dataBytes+36; memcpy(h+4,&riff,4); memcpy(h+8,"WAVE",4);
  memcpy(h+12,"fmt ",4); uint32_t fmt=16; memcpy(h+16,&fmt,4); uint16_t format=1,channels=1,bits=16;
  uint32_t rate=SAMPLE_RATE,byteRate=SAMPLE_RATE*2; uint16_t align=2;
  memcpy(h+20,&format,2); memcpy(h+22,&channels,2); memcpy(h+24,&rate,4); memcpy(h+28,&byteRate,4);
  memcpy(h+32,&align,2); memcpy(h+34,&bits,2); memcpy(h+36,"data",4); memcpy(h+40,&dataBytes,4);
}
bool recordMic() {
  if(recording) return false; recording=true; showMsg("Listening...","Speak now",4500);
  uint32_t sum=0; for(int i=0;i<256;i++) { sum+=analogRead(MIC_PIN); delayMicroseconds(150); }
  int dc=sum/256; uint32_t next=micros();
  for(size_t i=0;i<SAMPLE_COUNT;i++) {
    while((int32_t)(micros()-next)<0) delayMicroseconds(10);
    int32_t v=(analogRead(MIC_PIN)-dc)*12; if(v>30000)v=30000; if(v<-30000)v=-30000;
    pcm[i]=(int16_t)v; next+=SAMPLE_PERIOD_US;
  }
  recording=false; return true;
}
bool uploadMicWav() {
  if(!wsAuthenticated) { showMsg("Sara is ready"); return false; }
  size_t total=44+PCM_BYTES; uint8_t* wav=(uint8_t*)malloc(total);
  if(!wav) { Serial.println("WAV malloc failed"); return false; }
  makeWavHeader(wav,PCM_BYTES); memcpy(wav+44,pcm,PCM_BYTES);
  showMsg("Thinking...","",6000);
  bool ok=ws.sendBIN(wav,total); free(wav);
  Serial.printf("Voice upload: %s\n",ok?"sent":"failed");
  return ok;
}
void captureAndUpload() { if(recordMic()) uploadMicWav(); }

// ---------------- BACKEND MESSAGES ----------------
void handleServerText(const String& s) {
  JsonDocument d;
  if(deserializeJson(d,s)) { lastReply=s.substring(0,80); showMsg("Sara:",lastReply); return; }
  const char* type=d["type"]|""; const char* action=d["action"]|""; const char* source=d["source"]|"";
  const char* reply=d["text"]|d["reply"]|""; int track=d["track"]|0;

  if(!strcmp(type,"auth_ack")) {
    wsAuthenticated=true; Serial.println("Device authenticated by backend");
    uint32_t se=d["server_epoch"]|0;
    if(!clockTrusted && se>1700000000) { setClockEpoch((time_t)se); Serial.println("Clock trusted (backend)"); }
    inflightId=""; flushQueue();
    if(aRid>0) reportPlay(aPlays,aRun==0);
    return;
  }
  if(!strcmp(type,"schedule_sync")) { saveSchedule(d["routines"].as<JsonArray>()); return; }
  if(!strcmp(type,"routine_complete_ack")) {
    String id=d["event_id"]|""; bool ok=d["completed"]|false;
    if(id.length()) queueRemove(id);
    if(ok && aRid>0 && aDone) { clearActive(); showMsg("Great job!","Task completed",10000); }
    else if(!ok && aRid>0 && aDone) { clearActive(); showMsg("Okay!","Task not found",6000); }
    flushQueue(); return;
  }
  if(!strcmp(type,"sos_ack")) {
    String id=d["event_id"]|""; if(id.length()) queueRemove(id);
    showMsg("SOS sent","Help is on the way",10000); flushQueue(); return;
  }
  if(strlen(reply)) { lastReply=reply; }
  if(!strcmp(source,"schedule") || d["routine_id"].is<int>()) { onReminder(d); return; }
  if(strlen(reply)) showMsg("Sara:",String(reply).substring(0,80),10000);
  // The SOS audio already played locally on button press; do not replay it on acknowledgement.
  if(!strcmp(action,"play_track") && track>=1 && track<=99 && strcmp(source,"sos_ack")) playTrack(track);
}
void wsEvent(WStype_t t,uint8_t* p,size_t n) {
  if(t==WStype_CONNECTED) {
    wsAuthenticated=false; inflightId="";
    JsonDocument a; a["type"]="device_auth"; a["device_id"]=DEVICE_ID; a["token"]=DEVICE_AUTH_TOKEN;
    String out; serializeJson(a,out); ws.sendTXT(out); Serial.println("WS connected; auth sent");
  } else if(t==WStype_DISCONNECTED || t==WStype_ERROR) {
    wsAuthenticated=false; inflightId=""; Serial.println("WS disconnected");
  } else if(t==WStype_TEXT) {
    String s; s.reserve(n+1); for(size_t i=0;i<n;i++) s+=(char)p[i]; handleServerText(s);
  }
}

// ---------------- NETWORK ----------------
void wifiTick() {
  if(WiFi.status()==WL_CONNECTED) {
    if(!wifiWasUp) {
      wifiWasUp=true; digitalWrite(LED_PIN,HIGH); Serial.print("Wi-Fi up, IP "); Serial.println(WiFi.localIP());
      if(!wsStarted) { snprintf(wsPath,sizeof wsPath,"/ws/voice/%s",DEVICE_ID); ws.beginSSL(RENDER_HOST,RENDER_PORT,wsPath);
        ws.onEvent(wsEvent); ws.setReconnectInterval(5000); ws.enableHeartbeat(15000,3000,2); wsStarted=true; }
    }
    return;
  }
  if(wifiWasUp) { wifiWasUp=false; digitalWrite(LED_PIN,LOW); wsAuthenticated=false; }
  if(millis()-lastWiFi>=WIFI_RETRY_MS) { lastWiFi=millis(); WiFi.disconnect(); WiFi.begin(WIFI_SSID,WIFI_PASSWORD); }   // non-blocking
}

// ---------------- SENSORS ----------------
void drainGPS() {
  while(gpsSerial.available()) gps.encode(gpsSerial.read());
  gpsFix=gps.location.isValid() && gps.location.age()<5000;
  if(gpsFix) { latitude=gps.location.lat(); longitude=gps.location.lng(); }
  if(gps.satellites.isValid()) satellites=gps.satellites.value();
}
void readSensors() {
  if(mpuOK) { sensors_event_t a,g,t; mpu.getEvent(&a,&g,&t);
    ax=a.acceleration.x; ay=a.acceleration.y; az=a.acceleration.z; gx=g.gyro.x; gy=g.gyro.y; gz=g.gyro.z; tempC=t.temperature; }
  if(adsOK) adsA0=ads.readADC_SingleEnded(0);
  int lo=4095,hi=0; for(int i=0;i<80;i++) { int v=analogRead(MIC_PIN); if(v<lo)lo=v; if(v>hi)hi=v; delayMicroseconds(120); }
  micPeakToPeak=hi-lo;
}
void sendSensorUpdate() {
  if(!wsAuthenticated) return;
  JsonDocument d; d["type"]="sensor"; d["device_id"]=DEVICE_ID; d["gps_fix"]=gpsFix; d["satellites"]=satellites;
  d["gps_age_ms"]=gps.location.isValid()?(long)gps.location.age():-1;
  if(gpsFix) { d["latitude"]=latitude; d["longitude"]=longitude;
    d["altitude_m"]=gps.altitude.isValid()?gps.altitude.meters():0; d["speed_kmph"]=gps.speed.isValid()?gps.speed.kmph():0;
    d["hdop"]=gps.hdop.isValid()?gps.hdop.hdop():0; }
  d["mic_peak_to_peak"]=micPeakToPeak; d["ads_a0_raw"]=adsA0;
  d["accel_x"]=ax; d["accel_y"]=ay; d["accel_z"]=az; d["gyro_x"]=gx; d["gyro_y"]=gy; d["gyro_z"]=gz; d["temperature_c"]=tempC;
  d["clock_trusted"]=clockTrusted; d["schedule_cached"]=sCount;
  String out; serializeJson(d,out); ws.sendTXT(out);
}
void sendTelemetry() {
  if(WiFi.status()!=WL_CONNECTED || TS_TELEMETRY_CHANNEL_ID==0 || !strlen(TS_WRITE_API_KEY)) return;
  ThingSpeak.setField(1,gpsFix?(float)latitude:0.0f); ThingSpeak.setField(2,gpsFix?(float)longitude:0.0f);
  ThingSpeak.setField(3,(long)satellites); ThingSpeak.setField(4,ax); ThingSpeak.setField(5,ay);
  ThingSpeak.setField(6,az); ThingSpeak.setField(7,gx); ThingSpeak.setField(8,tempC);
  ThingSpeak.writeFields(TS_TELEMETRY_CHANNEL_ID,TS_WRITE_API_KEY);
}
void pollCommands() {
  if(WiFi.status()!=WL_CONNECTED || TS_COMMAND_CHANNEL_ID==0 || !strlen(TS_READ_API_KEY)) return;
  String c=ThingSpeak.readStringField(TS_COMMAND_CHANNEL_ID,1,TS_READ_API_KEY); c.trim();
  if(!c.length() || c==lastCommandText) return; lastCommandText=c;
  if(c=="PLAY_WELCOME") playTrack(1); else if(c=="PLAY_ENCOURAGEMENT") playTrack(2);
  else if(c=="PLAY_WATER") playTrack(5); else if(c=="PLAY_STUDY") playTrack(6);
}

// ---------------- BUTTONS ----------------
void buttons() {
  static bool prevSOS=HIGH, prevDone=HIGH; static unsigned long lastSOS=0, lastDone=0;
  bool x=digitalRead(SOS_PIN), d=digitalRead(DONE_PIN);
  if(prevSOS==HIGH && x==LOW && millis()-lastSOS>500) {              // SOS: highest priority, independent of routines
    lastSOS=millis(); listenPending=false;
    showMsg("SOS!","Calling your parent",12000);
    playTrack(SOS_TRACK);
    queueAdd("sos",0,"",0); flushQueue();
  }
  if(prevDone==HIGH && d==LOW && millis()-lastDone>500) {
    lastDone=millis();
    if(aRid>0 && !aDone) {                                           // only the currently active occurrence
      aDone=true; listenPending=false; saveActive();
      queueAdd("done",aRid,aDate,aRun); flushQueue();
      showMsg("Well done!",wsAuthenticated?"Telling your parent":"Saved - will send soon",10000);
    } else if(aRid>0) Serial.println("DONE already pressed; waiting for backend");
    else showMsg("No task now","Wait for my reminder");
  }
  prevSOS=x; prevDone=d;
}

// ---------------- SETUP / LOOP ----------------
void setup() {
  Serial.begin(115200); delay(300); Serial.println("\n=== SARA AI V3 PHASE 3 ===");
  setenv("TZ","IST-5:30",1); tzset(); bootSalt=esp_random();
  prefs.begin("sara",false);
  aRid=prefs.getInt("aRid",0); aDate=prefs.getString("aDate",""); aRun=prefs.getInt("aRun",0);
  aTitle=prefs.getString("aTitle",""); aTrack=prefs.getInt("aTrack",2); aPlays=prefs.getUChar("aPlays",0);
  aSecondAt=prefs.getUInt("aSecond",0); aStart=prefs.getUInt("aStart",0); aDone=prefs.getBool("aDone",false);
  playedKeys=prefs.getString("pk",""); parseSchedule(prefs.getString("sched","[]"));
  if(aRid>0) Serial.printf("Restored active routine %ld (plays=%u done=%d)\n",(long)aRid,aPlays,aDone);
  pinMode(LED_PIN,OUTPUT); digitalWrite(LED_PIN,LOW);
  pinMode(SOS_PIN,INPUT_PULLUP); pinMode(DONE_PIN,INPUT_PULLUP); pinMode(DF_BUSY,INPUT_PULLUP);
  analogReadResolution(12); analogSetPinAttenuation(MIC_PIN,ADC_11db); Wire.begin(SDA_PIN,SCL_PIN);
  oledOK=oled.begin(SSD1306_SWITCHCAPVCC,0x3C); showMsg("Starting...");
  adsOK=ads.begin(0x48); Serial.println(adsOK?"ADS1115 OK":"ADS1115 missing");
  mpuOK=mpu.begin(0x68); if(mpuOK) { mpu.setAccelerometerRange(MPU6050_RANGE_8_G); mpu.setGyroRange(MPU6050_RANGE_500_DEG); mpu.setFilterBandwidth(MPU6050_BAND_21_HZ); }
  Serial.println(mpuOK?"MPU6050 OK":"MPU6050 missing");
  gpsSerial.begin(9600,SERIAL_8N1,GPS_RX,GPS_TX);
  dfSerial.begin(9600,SERIAL_8N1,DF_RX,DF_TX); delay(800);
  playerOK=player.begin(dfSerial,true,true);
  if(playerOK) { player.volume(22); Serial.println("DFPlayer ready"); } else Serial.println("DFPlayer not detected");
  tsClient.setInsecure(); ThingSpeak.begin(tsClient);
  WiFi.mode(WIFI_STA); WiFi.setAutoReconnect(true); WiFi.begin(WIFI_SSID,WIFI_PASSWORD); lastWiFi=millis();
  showMsg("Hello! I am Sara","",3000);
}
void loop() {
  if(wsStarted) ws.loop();
  drainGPS();
  wifiTick(); clockTick();
  buttons();                                   // SOS/DONE checked every pass
  tickLocalScheduler(); tickReminder(); tickListening();
  if(millis()-lastFlush>=2000) { lastFlush=millis(); flushQueue(); }
  if(millis()-lastSensor>=SENSOR_MS) { lastSensor=millis(); readSensors(); }
  if(millis()-lastGPSUpload>=GPS_UPLOAD_MS) { lastGPSUpload=millis(); sendSensorUpdate(); }
  if(millis()-lastTelemetry>=TELEMETRY_MS) { lastTelemetry=millis(); sendTelemetry(); }
  if(millis()-lastCommand>=COMMAND_MS) { lastCommand=millis(); pollCommands(); }
  if(millis()-lastDisplay>=1000) { lastDisplay=millis(); refreshDisplay(); }
  delay(2);
}
