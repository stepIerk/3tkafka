# tui_frontend/kafka_listener.py

import asyncio
import json
import logging
import uuid

from aiokafka import AIOKafkaConsumer
from . import config

logger = logging.getLogger(__name__)

async def listen_for_events(game_id: str, queue: asyncio.Queue):
    """
    Слушает события из Kafka для конкретной игры и кладет их в очередь.
    """
    # Уникальный group_id для каждого запуска TUI, чтобы он получал все сообщения
    # с момента подписки, а не с последнего коммита общей группы.
    consumer = AIOKafkaConsumer(
        config.GAME_EVENTS_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"tui-frontend-group-{uuid.uuid4()}",
        auto_offset_reset='earliest'
    )
    
    await consumer.start()
    logger.info(f"Kafka listener started for game_id: {game_id}")
    try:
        async for msg in consumer:
            try:
                event = json.loads(msg.value.decode('utf-8'))
                # Фильтруем события, чтобы обрабатывать только те, что относятся к нашей игре
                if event.get("game_id") == game_id:
                    logger.info(f"Received relevant event: {event.get('type')}")
                    await queue.put(event)
            except json.JSONDecodeError:
                logger.error(f"Failed to decode Kafka message: {msg.value}")
            except Exception as e:
                logger.error(f"Error in Kafka listener: {e}", exc_info=True)
    except asyncio.CancelledError:
        logger.info("Kafka listener task cancelled.")
    finally:
        await consumer.stop()
        logger.info("Kafka listener stopped.")
