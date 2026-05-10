# history_service/config.py

import os

# Настройки подключения к Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

# Название топика, который слушаем
GAME_EVENTS_TOPIC = "game-events"

# ID группы консьюмера
HISTORY_SERVICE_GROUP_ID = "history-service-group"

# Путь к файлу базы данных SQLite
DATABASE_PATH = "history.db"
