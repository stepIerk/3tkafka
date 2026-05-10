# bot_service/config.py

import os
from dotenv import load_dotenv

# Загружаем переменные из .env файла
load_dotenv()

# Настройки подключения к Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

# Названия топиков Kafka
GAME_COMMANDS_TOPIC = "game-commands"
GAME_EVENTS_TOPIC = "game-events"

# ID группы консьюмера для Bot Service
BOT_SERVICE_GROUP_ID = "bot-service-group"

# Символ, за который играет бот
BOT_PLAYER_SYMBOL = "O"

# Ключ API для Groq
GROQ_API_KEY = os.getenv("GROQ_API_KEY")

if not GROQ_API_KEY:
    print("WARNING: GROQ_API_KEY environment variable not set. Bot will use random moves.")

# Модель Groq для использования
GROQ_MODEL = "llama3-70b-8192"
