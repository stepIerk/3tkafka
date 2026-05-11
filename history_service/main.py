# history_service/main.py

import asyncio
import json
import logging
from datetime import datetime

from aiokafka import AIOKafkaConsumer

from . import config
from . import database

# Настройка логирования
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

async def consume_and_save():
    """
    Основной цикл: слушает события из Kafka и сохраняет их в базу данных.
    """
    consumer = AIOKafkaConsumer(
        config.GAME_EVENTS_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=config.HISTORY_SERVICE_GROUP_ID,
        auto_offset_reset='earliest'
    )
    await consumer.start()
    logger.info(f"Consumer started, subscribed to '{config.GAME_EVENTS_TOPIC}'")
    try:
        async for msg in consumer:
            try:
                event = json.loads(msg.value.decode('utf-8'))
                game_id = event.get('game_id')
                event_type = event.get('type')
                
                if not game_id or not event_type:
                    logger.warning(f"Received event with missing game_id or type: {event}")
                    continue

                # Используем время получения сообщения как основное, если в событии нет своего
                timestamp = event.get('timestamp', datetime.utcnow().isoformat())
                
                await database.save_event(
                    game_id=game_id,
                    event_type=event_type,
                    payload=event,
                    timestamp=timestamp
                )

            except json.JSONDecodeError:
                logger.error(f"Failed to decode message JSON: {msg.value.decode('utf-8')}")
            except Exception as e:
                logger.error(f"Error processing and saving event: {e}", exc_info=True)

    finally:
        await consumer.stop()
        logger.info("Consumer stopped.")

async def main():
    logger.info("Starting History Service...")
    
    # Инициализируем базу данных
    await database.init_db()

    loop = asyncio.get_running_loop()
    consumer_task = loop.create_task(consume_and_save())

    shutdown_event = asyncio.Event()

    def signal_handler():
        logger.info("Shutdown signal received.")
        shutdown_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, signal_handler)
    
    logger.info("Press Ctrl+C to stop the service.")

    try:
        await shutdown_event.wait()
    finally:
        logger.info("Shutting down History Service...")
        consumer_task.cancel()
        await asyncio.gather(consumer_task, return_exceptions=True)
        # Закрываем соединение с БД при выходе
        await database.close_db()
        logger.info("History Service stopped.")


if __name__ == "__main__":
    import signal
    asyncio.run(main())
