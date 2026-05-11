# logic_service/config.py

import os

# Настройки подключения к Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:29092")

# Названия топиков Kafka
GAME_COMMANDS_TOPIC = "game-commands"
GAME_EVENTS_TOPIC = "game-events"

# ID группы консьюмера для Logic Service
LOGIC_SERVICE_GROUP_ID = "logic-service-group"
