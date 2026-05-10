# tui_frontend/config.py

import os

# URL для доступа к API Logic Service
LOGIC_SERVICE_URL = os.getenv("LOGIC_SERVICE_URL", "http://localhost:8013")

# Настройки подключения к Kafka для слушателя событий
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
GAME_EVENTS_TOPIC = "game-events"
