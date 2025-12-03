import asyncio
import logging
import json
import os
import certifi
import http
import websockets
from motor.motor_asyncio import AsyncIOMotorClient

# --- CONFIGURATION ---
MONGO_URI = os.environ.get('MONGO_URI', '')
PORT = int(os.environ.get("PORT", 8765))

logging.basicConfig(format='[%(levelname)s] %(message)s', level=logging.INFO)
logger = logging.getLogger("WSServer")

connected_clients = set()
clients_lock = asyncio.Lock()
mongo_client = None
signals_collection = None
deleted_collection = None

# --- BROADCASTING ---
async def broadcast_message(message):
    async with clients_lock:
        if not connected_clients: return
        # Serialize
        if isinstance(message, dict) and '_id' in message: del message['_id']
        msg_str = json.dumps(message)
        
        # Send
        await asyncio.gather(*[c.send(msg_str) for c in connected_clients], return_exceptions=True)

# --- DB WATCHER (The Magic Link) ---
async def watch_database():
    """Watches MongoDB for new signals from the Worker"""
    logger.info("👀 Watching Database for changes...")
    try:
        # Watch for inserts/updates in 'signals'
        async with signals_collection.watch() as stream:
            async for change in stream:
                if change['operationType'] in ['insert', 'update', 'replace']:
                    doc = change['fullDocument']
                    # Broadcast the new/updated signal to dashboard
                    await broadcast_message(doc)
    except Exception as e:
        logger.error(f"Watch Stream Error: {e}")
        # Simple retry logic
        await asyncio.sleep(5)
        asyncio.create_task(watch_database())

# --- WEBSOCKET HANDLER ---
async def websocket_handler(ws):
    async with clients_lock: connected_clients.add(ws)
    try:
        # Send History on Connect
        if signals_collection:
            cursor = signals_collection.find({}, {'_id': 0}).sort("timestamp", -1).limit(50)
            history = await cursor.to_list(length=50)
            for old in reversed(history): await ws.send(json.dumps(old))
            
        await ws.wait_closed()
    except: pass
    finally:
        async with clients_lock: connected_clients.discard(ws)

# --- HEALTH CHECK ---
async def health_check(connection, request):
    if request.path == "/health" or request.path == "/":
        return http.HTTPStatus.OK, [], b"OK"
    return None

async def main():
    global mongo_client, signals_collection, deleted_collection
    
    # 1. Start Server
    logger.info(f"🚀 Starting Web Server on port {PORT}...")
    server = await websockets.serve(
        websocket_handler, "0.0.0.0", PORT, 
        process_request=health_check, 
        ping_interval=30, ping_timeout=60
    )

    # 2. Connect DB
    if MONGO_URI:
        mongo_client = AsyncIOMotorClient(MONGO_URI, tlsCAFile=certifi.where())
        db = mongo_client["crypto_scraper"]
        signals_collection = db["signals"]
        deleted_collection = db["deleted_signals"]
        logger.info("✅ MongoDB Connected")
        
        # Start Watching DB
        asyncio.create_task(watch_database())

    await asyncio.get_running_loop().create_future() # Keep alive

if __name__ == '__main__':
    try: asyncio.run(main())
    except KeyboardInterrupt: pass