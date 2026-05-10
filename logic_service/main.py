# logic_service/main.py

import asyncio
import json
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime

from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import config
from .game_state import GameState

# Настройка логирования
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Хранилище состояний игр (в памяти)
# Ключ - game_id, значение - объект GameState
GAMES: dict[str, GameState] = {}

# Глобальные переменные для Kafka
kafka_producer = None
kafka_consumer = None
consumer_task = None


# --- Kafka-инфраструктура ---

async def send_kafka_event(topic: str, key: str, data: dict):
    """Асинхронно отправляет событие в указанный топик Kafka."""
    if not kafka_producer:
        logger.error("Kafka producer is not initialized.")
        return
    try:
        key_bytes = key.encode('utf-8')
        value_bytes = json.dumps(data).encode('utf-8')
        await kafka_producer.send_and_wait(topic, value=value_bytes, key=key_bytes)
        logger.info(f"Event '{data.get('type')}' sent to topic '{topic}' with key '{key}'")
    except Exception as e:
        logger.error(f"Failed to send event to Kafka: {e}")

async def consume_commands():
    """Главный цикл консьюмера для обработки команд из топика game-commands."""
    if not kafka_consumer:
        logger.error("Kafka consumer is not initialized.")
        return
    await kafka_consumer.start()
    logger.info(f"Consumer started, subscribed to '{config.GAME_COMMANDS_TOPIC}'")
    try:
        async for msg in kafka_consumer:
            try:
                command = json.loads(msg.value.decode('utf-8'))
                game_id = command.get('game_id')
                command_type = command.get('type')
                logger.info(f"Received command: {command_type} for game {game_id}")

                if command_type == 'CreateGame':
                    await handle_create_game(command)
                elif command_type == 'MakeMove':
                    await handle_make_move(command)
                else:
                    logger.warning(f"Unknown command type: {command_type}")
            except json.JSONDecodeError:
                logger.error("Failed to decode message JSON.")
            except Exception as e:
                logger.error(f"Error processing command: {e}", exc_info=True)
    finally:
        await kafka_consumer.stop()
        logger.info("Consumer stopped.")

# --- Обработчики команд ---

async def handle_create_game(command: dict):
    """Обрабатывает команду создания новой игры."""
    game_id = command.get('game_id')
    player_x = command.get('player_x', 'human')
    player_o = command.get('player_o', 'bot')

    if not game_id:
        logger.error("CreateGame command is missing game_id")
        return

    # Создаем и сохраняем состояние новой игры
    GAMES[game_id] = GameState(player_x=player_x, player_o=player_o)
    logger.info(f"Game '{game_id}' created. Player X: {player_x}, Player O: {player_o}")

    # Отправляем событие о создании игры
    event = {
        "type": "GameCreated",
        "game_id": game_id,
        "player_x": player_x,
        "player_o": player_o,
        "timestamp": datetime.utcnow().isoformat(),
    }
    await send_kafka_event(config.GAME_EVENTS_TOPIC, game_id, event)

async def handle_make_move(command: dict):
    """Обрабатывает команду хода игрока."""
    game_id = command.get('game_id')
    player = command.get('player')
    position = command.get('position')
    
    game = GAMES.get(game_id)

    # Валидация
    if not game:
        reason = f"Game with id '{game_id}' not found."
        await send_kafka_event(config.GAME_EVENTS_TOPIC, game_id, {
            "type": "InvalidMove", "game_id": game_id, "player": player, "reason": reason, "attempted_position": position
        })
        logger.warning(f"Invalid move for game {game_id}: {reason}")
        return

    if game.status == 'FINISHED':
        reason = "Game is already over."
        await send_kafka_event(config.GAME_EVENTS_TOPIC, game_id, {
            "type": "InvalidMove", "game_id": game_id, "player": player, "reason": reason, "attempted_position": position
        })
        logger.warning(f"Invalid move for game {game_id}: {reason}")
        return

    if game.next_player != player:
        reason = f"It's not player {player}'s turn."
        await send_kafka_event(config.GAME_EVENTS_TOPIC, game_id, {
            "type": "InvalidMove", "game_id": game_id, "player": player, "reason": reason, "attempted_position": position
        })
        logger.warning(f"Invalid move for game {game_id}: {reason}")
        return

    row, col = position
    if not game.make_move(player, row, col):
        reason = f"Position [{row}, {col}] is invalid or already taken."
        await send_kafka_event(config.GAME_EVENTS_TOPIC, game_id, {
            "type": "InvalidMove", "game_id": game_id, "player": player, "reason": reason, "attempted_position": position
        })
        logger.warning(f"Invalid move for game {game_id}: {reason}")
        return
    
    # Если ход успешный, отправляем событие MoveMade
    move_made_event = {
        "type": "MoveMade",
        "game_id": game_id,
        "player": player,
        "position": position,
        "board": game.board,
        "next_player": game.next_player,
        "move_number": game.move_count,
    }
    await send_kafka_event(config.GAME_EVENTS_TOPIC, game_id, move_made_event)

    # Проверяем, не закончилась ли игра
    if game.status == 'FINISHED':
        game_over_event = {
            "type": "GameOver",
            "game_id": game_id,
            "result": game.winner,
            "final_board": game.board,
        }
        await send_kafka_event(config.GAME_EVENTS_TOPIC, game_id, game_over_event)
        # Можно удалить игру из памяти через некоторое время, но для простоты оставим
        logger.info(f"Game {game_id} finished. Result: {game.winner}")

# --- FastAPI приложение ---

app = FastAPI(title="Tic-Tac-Toe Logic Service")

@app.on_event("startup")
async def startup_event():
    """Выполняется при старте приложения: подключается к Kafka."""
    global kafka_producer, kafka_consumer, consumer_task
    
    logger.info("Starting up Logic Service...")
    
    kafka_ready = False
    for i in range(5): # 5 попыток подключения
        try:
            logger.info(f"Connecting to Kafka (attempt {i+1}/5)...")
            kafka_producer = AIOKafkaProducer(
                bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                request_timeout_ms=5000
            )
            await kafka_producer.start()
            
            kafka_consumer = AIOKafkaConsumer(
                config.GAME_COMMANDS_TOPIC,
                bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                group_id=config.LOGIC_SERVICE_GROUP_ID,
                auto_offset_reset='earliest',
                request_timeout_ms=5000
            )
            
            logger.info("Kafka connection successful.")
            kafka_ready = True
            break
        except Exception as e:
            logger.warning(f"Kafka connection failed: {e}. Retrying in 5 seconds...")
            if kafka_producer:
                try:
                    await kafka_producer.stop()
                except Exception:
                    pass
            await asyncio.sleep(5)

    if not kafka_ready:
        logger.critical("Could not connect to Kafka after several attempts. Application will not start correctly.")
        # Лучше просто залогировать и позволить uvicorn запуститься, 
        # чтобы можно было увидеть ошибку через HTTP, а не падать молча.
        return

    consumer_task = asyncio.create_task(consume_commands())
    logger.info("Logic Service started successfully with Kafka connection.")

@app.on_event("shutdown")
async def shutdown_event():
    """Выполняется при остановке приложения: отключается от Kafka."""
    global consumer_task
    logger.info("Shutting down Logic Service...")
    
    if consumer_task:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            logger.info("Consumer task successfully cancelled.")

    if kafka_producer:
        await kafka_producer.stop()
    
    logger.info("Logic Service shut down successfully.")


class CreateGameRequest(BaseModel):
    player_x: str = Field(default="human", description="Идентификатор игрока X")
    player_o: str = Field(default="bot", description="Идентификатор игрока O")

class MakeMoveRequest(BaseModel):
    player: str = Field(..., description="Игрок, делающий ход ('X' или 'O')")
    position: list[int] = Field(..., description="Координаты хода, [row, col]")

@app.post("/api/games", status_code=202)
async def create_game_endpoint(request: CreateGameRequest):
    """
    Эндпоинт для создания новой игры.
    Отправляет команду CreateGame в Kafka.
    """
    game_id = str(uuid.uuid4())
    command = {
        "type": "CreateGame",
        "game_id": game_id,
        "player_x": request.player_x,
        "player_o": request.player_o,
    }
    await send_kafka_event(config.GAME_COMMANDS_TOPIC, game_id, command)
    return {"message": "CreateGame command sent.", "game_id": game_id}

@app.post("/api/games/{game_id}/moves", status_code=202)
async def make_move_endpoint(game_id: str, request: MakeMoveRequest):
    """
    Эндпоинт для выполнения хода.
    Отправляет команду MakeMove в Kafka.
    """
    if not game_id:
        raise HTTPException(status_code=400, detail="game_id is required")

    command = {
        "type": "MakeMove",
        "game_id": game_id,
        "player": request.player,
        "position": request.position,
    }
    await send_kafka_event(config.GAME_COMMANDS_TOPIC, game_id, command)
    return {"message": "MakeMove command sent."}

@app.get("/")
def read_root():
    if kafka_producer and kafka_producer._sender.sender_task.done():
         return {"message": "Logic Service is running, but Kafka producer is not connected."}
    return {"message": "Logic Service is running"}

# --- Точка входа для запуска ---

if __name__ == "__main__":
    import uvicorn
    logger.info("Starting uvicorn for Logic Service on port 8013")
    uvicorn.run("logic_service.main:app", host="0.0.0.0", port=8013, reload=True)
