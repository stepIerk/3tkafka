# tui_frontend/api_client.py

import httpx
import logging
from . import config

logger = logging.getLogger(__name__)

class ApiClient:
    """
    HTTP-клиент для взаимодействия с API Logic Service.
    """
    def __init__(self):
        self.base_url = config.LOGIC_SERVICE_URL
        # Используем асинхронный клиент
        self.client = httpx.AsyncClient(base_url=self.base_url, timeout=10.0)

    async def close(self):
        """Закрывает сессию клиента."""
        await self.client.aclose()

    async def create_new_game(self) -> str | None:
        """
        Отправляет запрос на создание новой игры.

        Возвращает:
            str | None: ID созданной игры или None в случае ошибки.
        """
        try:
            logger.info("Requesting to create a new game...")
            response = await self.client.post("/api/games", json={
                "player_x": "human",
                "player_o": "bot"
            })
            response.raise_for_status()  # Вызовет исключение для кодов 4xx/5xx
            data = response.json()
            game_id = data.get("game_id")
            logger.info(f"New game created with ID: {game_id}")
            return game_id
        except httpx.RequestError as e:
            logger.error(f"HTTP request to create game failed: {e}")
            return None
        except Exception as e:
            logger.error(f"An unexpected error occurred while creating game: {e}")
            return None

    async def send_move(self, game_id: str, player: str, position: list[int]) -> bool:
        """
        Отправляет ход игрока на сервер.

        Возвращает:
            bool: True, если запрос был успешно отправлен, иначе False.
        """
        try:
            logger.info(f"Sending move for game {game_id}: player {player}, position {position}")
            response = await self.client.post(f"/api/games/{game_id}/moves", json={
                "player": player,
                "position": position
            })
            response.raise_for_status()
            logger.info(f"Move sent successfully. Server response: {response.status_code}")
            return True
        except httpx.RequestError as e:
            logger.error(f"HTTP request to send move failed: {e}")
            return False
        except Exception as e:
            logger.error(f"An unexpected error occurred while sending move: {e}")
            return False

