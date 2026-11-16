import os, json, time
from datetime import datetime, timezone
from typing import Dict, Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title='Sara AI API', version='1.0.0')
app.add_middleware(CORSMiddleware, allow_origins=['*'], allow_methods=['*'], allow_headers=['*'])
OPENAI_API_KEY = os.getenv('OPENAI_API_KEY', '').strip()
OPENAI_MODEL = os.getenv('OPENAI_MODEL', 'gpt-4o-mini')
DEVICE_ID = os.getenv('DEVICE_ID', 'ESP32_001')
latest: Dict[str, Any] = {}
clients: Dict[str, WebSocket] = {}

class ChatRequest(BaseModel):
    message: str
    device_id: str = DEVICE_ID

class DeviceEvent(BaseModel):
    event: str
    device_id: str = DEVICE_ID
    value: Any = None

@app.get('/health')
def health():
    return {'status':'ok','service':'Sara AI','version':'1.0.0'}

@app.get('/', response_class=HTMLResponse)
def home():
    with open('static/index.html', encoding='utf-8') as f: return f.read()

@app.get('/api/v1/config')
def config():
    return {'device_id': DEVICE_ID, 'websocket_path': f'/ws/voice/{DEVICE_ID}', 'ai_enabled': bool(OPENAI_API_KEY)}

@app.get('/api/v1/status/{device_id}')
def status(device_id: str):
    return latest.get(device_id, {'device_id':device_id,'connected':device_id in clients,'last_seen':None})

@app.post('/api/v1/chat')
async def chat(req: ChatRequest):
    reply = None
    if OPENAI_API_KEY:
        try:
            from openai import OpenAI
            client = OpenAI(api_key=OPENAI_API_KEY)
            result = client.chat.completions.create(model=OPENAI_MODEL, messages=[
                {'role':'system','content':'You are Sara, a gentle, encouraging routine companion for children aged 5–8. Use simple, friendly English. Keep replies short. For emergencies, tell the child to contact a trusted adult; you are not an emergency service.'},
                {'role':'user','content':req.message}
            ], max_tokens=120)
            reply = result.choices[0].message.content
        except Exception:
            reply = None
    if not reply:
        msg=req.message.lower()
        if any(x in msg for x in ['hello','hi','hey']): reply='Hello, little star! I am Sara. What shall we do next?'
        elif 'water' in msg: reply='Great idea! Take a few sips of water. Your body will thank you!'
        elif 'study' in msg or 'homework' in msg: reply='Let us do one small task at a time. You can do it!'
        elif 'done' in msg: reply='Wonderful work! I am proud of your effort. Keep shining!'
        else: reply='I am here with you. Tell me what you would like help with.'
    return {'device_id':req.device_id,'reply':reply,'mode':'openai' if OPENAI_API_KEY else 'fallback'}

@app.post('/api/v1/device/event')
async def device_event(event: DeviceEvent):
    latest[event.device_id]={'device_id':event.device_id,'connected':event.device_id in clients,'event':event.event,'value':event.value,'last_seen':datetime.now(timezone.utc).isoformat()}
    return {'ok':True,'message':'Event received'}

@app.websocket('/ws/voice/{device_id}')
async def device_ws(ws: WebSocket, device_id: str):
    await ws.accept(); clients[device_id]=ws
    latest[device_id]={'device_id':device_id,'connected':True,'last_seen':datetime.now(timezone.utc).isoformat()}
    try:
        await ws.send_json({'type':'connected','device_id':device_id,'message':'Sara AI connected'})
        while True:
            raw=await ws.receive_text()
            try: data=json.loads(raw)
            except json.JSONDecodeError: data={'type':'text','message':raw}
            latest[device_id]={'device_id':device_id,'connected':True,'last_seen':datetime.now(timezone.utc).isoformat(),'last_event':data}
            if data.get('type')=='chat' or data.get('message'):
                result=await chat(ChatRequest(message=str(data.get('message','')),device_id=device_id))
                await ws.send_json({'type':'reply','text':result['reply']})
            else:
                await ws.send_json({'type':'ack','message':'Event received'})
    except WebSocketDisconnect:
        pass
    finally:
        clients.pop(device_id,None)
        if device_id in latest: latest[device_id]['connected']=False
