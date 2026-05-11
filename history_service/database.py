# history_service/database.py

import aiosqlite
import json
import logging
from . import config

logger = logging.getLogger(__name__)

# history_service/database.py

import aiosqlite
import json
import logging
from . import config

logger = logging.getLogger(__name__)

# Глобальная переменная для хранения соединения с БД
db: aiosqlite.Connection | None = None

async def init_db():
    """
    Инициализирует базу данных и создает постоянное соединение.
    """
    global db
    try:
        db = await aiosqlite.connect(config.DATABASE_PATH)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS game_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                game_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                payload TEXT NOT NULL,
                timestamp TEXT NOT NULL
            )
        """)
        await db.commit()
        logger.info("Database initialized and connection created successfully.")
    except Exception as e:
        logger.error(f"Failed to initialize database: {e}")
        db = None # Сбрасываем соединение в случае ошибки
        raise

async def close_db():
    """Закрывает соединение с базой данных."""
    global db
    if db:
        await db.close()
        db = None
        logger.info("Database connection closed.")

async def save_event(game_id: str, event_type: str, payload: dict, timestamp: str):
    """
    Сохраняет одно событие в базу данных, используя существующее соединение.
    """
    if not db:
        logger.error("Database connection is not available. Cannot save event.")
        return
        
    try:
        payload_str = json.dumps(payload)
        await db.execute(
            "INSERT INTO game_events (game_id, event_type, payload, timestamp) VALUES (?, ?, ?, ?)",
            (game_id, event_type, payload_str, timestamp)
        )
        await db.commit()
        logger.info(f"Event '{event_type}' for game '{game_id}' saved to database.")
    except Exception as e:
        logger.error(f"Failed to save event to database: {e}")
