import os
import asyncio
import logging
import time
import unicodedata
import certifi
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import PyMongoError

# --- CONFIGURATION ---
API_ID = int(os.environ.get('API_ID', 0))
API_HASH = os.environ.get('API_HASH', '')
BOT_TOKEN = os.environ.get('BOT_TOKEN', '')
BOT_CHAT_ID = os.environ.get('BOT_CHAT_ID', '')
SESSION_STRING = os.environ.get('SESSION_STRING', '')
MONGO_URI = os.environ.get('MONGO_URI', '')

# --- GLOBAL STATE ---
mongo_client = None
signals_collection = None
deleted_collection = None
CHANNEL_NAMES_CACHE = {}

# --- CHANNELS ---
CHANNELS = {
    'public': ['Binancesignalwithishara', 'me'],
    'vip': [-1002138095358, -1001905653511]
}

# --- LOGGING ---
logging.basicConfig(
    format='[%(levelname)s] %(asctime)s: %(message)s',
    level=logging.INFO,
    datefmt='%H:%M:%S'
)
logger = logging.getLogger("ScraperWorker")

# --- REGEX & PATTERNS (Same as before) ---
BLACKLIST_PAIRS = {'CHAT', 'START', 'JOIN', 'PREMIUM', 'VIP', 'ADMIN', 'SIGNAL', 'TODAY', 'RESULTS', 'FEEDBACK', 'RISK'}
PATTERNS = {
    'pair_strict': r'(?:⚡|🔥|\#|\$)?\s*([A-Z0-9]{2,8}(?:[/-][A-Z0-9]{2,8})?)',
    'direction': r'\b(Long|Short|Buy|Sell)\b',
    'entry': r'(?:Entry|Buy|Sell|Short|Long|EP|Enter|Price|Above|Below|At)(?:\s*(?:Long|Short|Zone|Range|Price|Target|at|Above|Below|\-)?)?[\s:-]*([0-9\.,\s\-]+)',
    'targets': r'(?:Target\s*s?|TP\s*s?|Profit|Take\s*Profit|T\.P)[\s\n:-]*(wait|wating|[0-9\.,\s\-/✅]+)',
    'leverage': r'(?:Lev(?:erage)?\s*|Margin\s*)?[:\s\-]*(?:Cross|Iso|Isolated)?\s*([0-9]+[xX](?:\s*or\s*[xX]?[0-9]+[xX]?)?)',
    'stop_loss': r'(?:SL|Stop\s*Loss)[\s:-]*(wait|wating|[0-9\.]+)'
}

# --- HELPER FUNCTIONS ---
def get_clean_id(id_value):
    try: return abs(int(id_value))
    except: return 0

async def is_deleted(signal_id):
    if deleted_collection is None: return False
    return await deleted_collection.find_one({'id': signal_id}) is not None

async def save_signal_to_db(signal_data):
    if not signals_collection: return False
    if await is_deleted(signal_data['id']): return False
    try:
        existing = await signals_collection.find_one({'id': signal_data['id']})
        # Preserve source name if updating
        if existing and signal_data.get('source') == 'Backfill' and existing.get('source') != 'Backfill':
            signal_data['source'] = existing['source']
            
        await signals_collection.update_one({'id': signal_data['id']}, {'$set': signal_data}, upsert=True)
        return existing is None
    except Exception as e:
        logger.error(f"DB Error: {e}")
        return False

# --- PARSING ENGINE (Same Logic) ---
def parse_signal(text, timestamp=None, custom_id=None):
    if not text: return None
    normalized_text = unicodedata.normalize('NFKC', text)
    clean_text = normalized_text.replace('**', '').replace('__', '').replace('`', '').strip()
    
    pair_match = re.search(PATTERNS['pair_strict'], clean_text, re.IGNORECASE)
    if not pair_match: return None
    
    raw_pair = pair_match.group(1).upper().replace('/', '')
    if raw_pair in BLACKLIST_PAIRS or len(raw_pair) < 3: return None
    
    is_major = any(x in raw_pair for x in ['USD', 'BTC', 'ETH', 'SOL', 'BNB'])
    has_direction = re.search(PATTERNS['direction'], clean_text, re.IGNORECASE)
    if not is_major and not has_direction: return None

    signal = {
        'id': str(custom_id or int(time.time()*1000)),
        'pair': raw_pair,
        'raw_text': clean_text,
        'timestamp': timestamp or time.time(),
        'status': 'pending'
    }

    # Extract Fields
    if d_match := re.search(PATTERNS['direction'], clean_text, re.IGNORECASE):
        d = d_match.group(1).capitalize()
        signal['direction'] = 'Long' if d in ['Buy','Long'] else ('Short' if d in ['Sell','Short'] else d)
    else: signal['direction'] = 'Unknown'

    if e_match := re.search(PATTERNS['entry'], clean_text, re.IGNORECASE):
        raw = e_match.group(1).strip().lstrip('-').strip()
        signal['entry'] = 'Market' if any(x in raw.lower() for x in ['market','cmp','current']) else raw
    else: signal['entry'] = 'Market'

    if t_match := re.search(PATTERNS['targets'], clean_text, re.IGNORECASE | re.DOTALL):
        raw = t_match.group(1).replace('\n', ' ')
        signal['targets'] = ['Wait'] if 'wait' in raw.lower() else [t.strip() for t in re.split(r'\/|,|\s\-\s|\s+', raw) if t.strip() and t.strip() not in ['-','TP','%']]
    else: signal['targets'] = []

    if l_match := re.search(PATTERNS['leverage'], clean_text, re.IGNORECASE):
        signal['leverage'] = l_match.group(1).strip()
    else: signal['leverage'] = 'Standard'

    if s_match := re.search(PATTERNS['stop_loss'], clean_text, re.IGNORECASE):
        signal['stop_loss'] = s_match.group(1).strip()

    return signal

# --- MAIN ---
async def main():
    global mongo_client, signals_collection, deleted_collection

    # 1. Connect DB
    if MONGO_URI:
        try:
            mongo_client = AsyncIOMotorClient(MONGO_URI, tlsCAFile=certifi.where(), serverSelectionTimeoutMS=5000)
            db = mongo_client["crypto_scraper"]
            signals_collection = db["signals"]
            deleted_collection = db["deleted_signals"]
            await signals_collection.create_index("id", unique=True)
            logger.info("✅ MongoDB Connected")
        except Exception as e:
            logger.critical(f"DB Failed: {e}"); return

    # 2. Connect Telegram
    if SESSION_STRING:
        try:
            client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
            logger.info("🔌 Connecting Telegram...")
            await client.start()
            
            # Cache Warmup
            try:
                async for dialog in client.iter_dialogs(limit=100):
                    CHANNEL_NAMES_CACHE[get_clean_id(dialog.id)] = dialog.name
            except: pass

            valid_channels_set = set()
            for chat in CHANNELS['public'] + CHANNELS['vip']:
                clean = get_clean_id(chat)
                valid_channels_set.add(clean)
                if clean not in CHANNEL_NAMES_CACHE:
                    # Try fetch if missing
                    try: 
                        ent = await client.get_entity(chat)
                        CHANNEL_NAMES_CACHE[clean] = getattr(ent, 'title', 'Unknown')
                    except: pass

            # Event Handler
            @client.on(events.NewMessage)
            async def handler(event):
                clean_id = get_clean_id(event.chat_id)
                if clean_id not in valid_channels_set and not event.is_private: return
                
                unique_id = f"tg_{clean_id}_{event.id}"
                if await is_deleted(unique_id): return

                parsed = parse_signal(event.text, timestamp=event.date.timestamp(), custom_id=unique_id)
                if parsed:
                    vip_ids = {get_clean_id(x) for x in CHANNELS['vip']}
                    parsed['type'] = 'VIP' if clean_id in vip_ids else 'Public'
                    parsed['source'] = CHANNEL_NAMES_CACHE.get(clean_id, 'Channel')
                    
                    is_new = await save_signal_to_db(parsed)
                    if is_new: logger.info(f"🚀 New Signal Saved: {parsed['pair']}")
            
            # Keep Alive
            logger.info("✅ Scraper Worker Running...")
            await client.run_until_disconnected()

        except Exception as e:
            logger.error(f"Telegram Error: {e}")

if __name__ == '__main__':
    try: asyncio.run(main())
    except KeyboardInterrupt: pass