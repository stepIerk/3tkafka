# bot_service/main.py

import asyncio
import json
import logging
import random
import uuid

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from groq import Groq, AsyncGroq, GroqError

from . import config

# Настройка логирования
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Инициализация клиента Groq
groq_client = None
if config.GROQ_API_KEY:
    groq_client = AsyncGroq(api_key=config.GROQ_API_KEY)
    logger.info("Groq API client initialized.")
else:
    logger.warning("Groq API key not found. Bot will use fallback random move logic.")

async def send_kafka_command(topic: str, key: str, data: dict):
    """Отправляет команду в Kafka."""
    producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS)
    await producer.start()
    try:
        key_bytes = key.encode('utf-8')
        value_bytes = json.dumps(data).encode('utf-8')
        await producer.send_and_wait(topic, value=value_bytes, key=key_bytes)
        logger.info(f"Command '{data.get('type')}' sent to topic '{topic}' with key '{key}'")
    except Exception as e:
        logger.error(f"Failed to send command to Kafka: {e}")
    finally:
        await producer.stop()

def get_random_move(board: list[list[str]]) -> list[int]:
    """Возвращает случайный допустимый ход."""
    empty_cells = []
    for r, row in enumerate(board):
        for c, cell in enumerate(row):
            if cell == '':
                empty_cells.append([r, c])
    
    if not empty_cells:
        # Этого не должно произойти в нормальном потоке игры, но на всякий случай
        return [-1, -1] 
        
    return random.choice(empty_cells)

async def get_bot_move(board: list[list[str]]) -> list[int]:
    """
    Определяет ход бота.
    Сначала пытается получить ход от Groq API.
    Если не удается, использует случайный ход в качестве запасного варианта.
    """
    if not groq_client:
        logger.info("Using fallback: generating a random move.")
        return get_random_move(board)

    # Формируем промпт для LLM
    prompt = f"""You are playing tic-tac-toe as player 'O'.
The board is a 3x3 grid. Empty cells are represented as empty strings.
Current board state:
{json.dumps(board)}
It is your turn (O). Choose ONE empty cell to make your move.
You must return ONLY valid JSON with format: {{"row": <int 0-2>, "col": <int 0-2>}}
Do not include any other text, explanations, or markdown formatting.
Choose strategically: win if possible, block opponent's winning moves, otherwise pick the best strategic position.
"""
    
    logger.info("Requesting move from Groq API...")
    try:
        chat_completion = await groq_client.chat.completions.create(
            messages=[{"role": "user", "content": prompt}],
            model=config.GROQ_MODEL,
            temperature=0.7,
            response_format={"type": "json_object"},
        )
        response_text = chat_completion.choices[0].message.content
        logger.info(f"Groq API response: {response_text}")

        # Парсим JSON-ответ
        move_data = json.loads(response_text)
        row, col = move_data['row'], move_data['col']

        # Проверяем, что ход валиден
        if 0 <= row < 3 and 0 <= col < 3 and board[row][col] == '':
            logger.info(f"Groq API suggested a valid move: [{row}, {col}]")
            return [row, col]
        else:
            logger.warning(f"Groq API suggested an invalid move: [{row}, {col}]. Falling back to random.")
            return get_random_move(board)

    except GroqError as e:
        logger.error(f"Groq API error: {e}. Falling back to random move.")
        return get_random_move(board)
    except (json.JSONDecodeError, KeyError, TypeError) as e:
        logger.error(f"Failed to parse Groq API response: {e}. Falling back to random move.")
        return get_random_move(board)
    except Exception as e:
        logger.error(f"An unexpected error occurred while getting bot move: {e}. Falling back to random.")
        return get_random_move(board)

async def consume_events():
    """Основной цикл консьюмера для обработки событий из топика game-events."""
    consumer = AIOKafkaConsumer(
        config.GAME_EVENTS_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=config.BOT_SERVICE_GROUP_ID,
        auto_offset_reset='earliest',
        # Генерируем уникальный client_id, чтобы избежать конфликтов при перезапуске
        client_id=f"bot-service-{uuid.uuid4()}"
    )
    await consumer.start()
    logger.info(f"Consumer started, subscribed to '{config.GAME_EVENTS_TOPIC}'")
    try:
        async for msg in consumer:
            try:
                event = json.loads(msg.value.decode('utf-8'))
                event_type = event.get('type')

                # Бот реагирует только на событие MoveMade, когда следующий ход за ним
                if event_type == 'MoveMade' and event.get('next_player') == config.BOT_PLAYER_SYMBOL:
                    game_id = event.get('game_id')
                    board = event.get('board')
                    logger.info(f"Bot's turn in game {game_id}. Current board: {board}")

                    # Небольшая задержка для имитации "размышлений"
                    await asyncio.sleep(random.uniform(0.5, 1.5))
                    
                    # Получаем ход бота
                    bot_position = await get_bot_move(board)

                    if bot_position == [-1, -1]:
                        logger.warning(f"No available moves for bot in game {game_id}. Skipping.")
                        continue

                    # Формируем и отправляем команду MakeMove
                    command = {
                        "type": "MakeMove",
                        "game_id": game_id,
                        "player": config.BOT_PLAYER_SYMBOL,
                        "position": bot_position,
                    }
                    await send_kafka_command(config.GAME_COMMANDS_TOPIC, game_id, command)
            
            except json.JSONDecodeError:
                logger.error("Failed to decode message JSON.")
            except Exception as e:
                logger.error(f"Error processing event: {e}", exc_info=True)

    finally:
        await consumer.stop()
        logger.info("Consumer stopped.")

async def main():
    logger.info("Starting Bot Service...")
    
    loop = asyncio.get_running_loop()
    consumer_task = loop.create_task(consume_events())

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
        logger.info("Shutting down Bot Service...")
        consumer_task.cancel()
        # Ждем завершения задачи консьюмера, чтобы выполнился блок finally
        await asyncio.gather(consumer_task, return_exceptions=True)
        logger.info("Bot Service stopped.")

if __name__ == "__main__":
    import signal
    asyncio.run(main())
