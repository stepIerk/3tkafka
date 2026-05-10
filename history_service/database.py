# history_service/database.py

import aiosqlite
import json
import logging
from . import config

logger = logging.getLogger(__name__)

async def init_db():
    """
    Инициализирует базу данных. Создает таблицу 'game_events', если она не существует.
    """
    try:
        async with aiosqlite.connect(config.DATABASE_PATH) as db:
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
            logger.info("Database initialized successfully.")
    except Exception as e:
        logger.error(f"Failed to initialize database: {e}")
        raise

async def save_event(game_id: str, event_type: str, payload: dict, timestamp: str):
    """
    Сохраняет одно событие в базу данных.
    """
    try:
        async with aiosqlite.connect(config.DATABASE_PATH) as db:
            payload_str = json.dumps(payload)
            await db.execute(
                "INSERT INTO game_events (game_id, event_type, payload, timestamp) VALUES (?, ?, ?, ?)",
                (game_id, event_type, payload_str, timestamp)
            )
            await db.commit()
            logger.info(f"Event '{event_type}' for game '{game_id}' saved to database.")
    except Exception as e:
        logger.error(f"Failed to save event to database: {e}")
