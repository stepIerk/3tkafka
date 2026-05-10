# tui_frontend/app.py
import asyncio
import logging
from textual.app import App, ComposeResult
from textual.containers import Container, Grid
from textual.reactive import reactive
from textual.screen import ModalScreen
from textual.widgets import Button, Footer, Header, Static

from .api_client import ApiClient
from .kafka_listener import listen_for_events

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - TUI - %(levelname)s - %(message)s',
    filename='tui.log',
    filemode='w'
)
logger = logging.getLogger(__name__)

# --- Вспомогательные виджеты и экраны ---

class Notification(Static):
    """Виджет для временных уведомлений в верхней части экрана."""
    def on_mount(self) -> None:
        self.display = False

    def show(self, message: str, duration: int = 3, level: str = "info") -> None:
        self.update(message)
        self.display = True
        self.remove_class("info", "error")
        self.add_class(level)
        self.set_timer(duration, self.hide)

    def hide(self) -> None:
        self.display = False

class GameOverScreen(ModalScreen[bool]):
    """Модальный экран, показываемый при завершении игры."""
    def __init__(self, result_message: str):
        self.result_message = result_message
        super().__init__()

    def compose(self) -> ComposeResult:
        with Grid(id="game-over-dialog"):
            yield Static(self.result_message, id="game-over-message")
            yield Button("Играть снова", variant="primary", id="play-again")
            yield Button("Выход", id="quit-game")

    def on_button_pressed(self, event: Button.Pressed) -> None:
        if event.button.id == "play-again":
            self.dismiss(True)
        else:
            self.dismiss(False)

# --- Основное приложение ---

class TicTacToeApp(App):
    """Textual-приложение для игры в крестики-нолики."""

    CSS_PATH = "app.css"
    BINDINGS = [("q", "quit", "Выход")]

    # Реактивные переменные для управления состоянием
    board = reactive([['' for _ in range(3)] for _ in range(3)], init=False)
    status_message = reactive("Добро пожаловать!", init=False)
    input_locked = reactive(True, init=False)

    def __init__(self):
        super().__init__()
        self.api_client = ApiClient()
        self.kafka_queue = asyncio.Queue()
        self.game_id: str | None = None
        self.kafka_listener_task: asyncio.Task | None = None

    def compose(self) -> ComposeResult:
        yield Header(name="Крестики-нолики на Kafka")
        yield Notification(id="notification")
        
        # Контейнер для стартового экрана
        yield Container(
            Static("Крестики-нолики", id="title"),
            Button("Начать новую игру", variant="success", id="start-game-button"),
            id="start-screen"
        )
        
        # Контейнер для игрового процесса (изначально скрыт)
        yield Container(
            Grid(id="board"),
            id="game-container"
        )
        
        yield Static(id="status-bar")
        yield Footer()

    async def on_mount(self) -> None:
        """Настраиваем UI при запуске."""
        self.query_one("#game-container").display = False
        self.status_message = "Нажмите 'Начать новую игру', чтобы играть."
        self.run_worker(self.process_kafka_queue, exclusive=True)

    def watch_status_message(self, message: str) -> None:
        if self.is_mounted:
            self.query_one("#status-bar").update(message)

    def watch_board(self, new_board: list[list[str]]) -> None:
        if not self.is_mounted:
            return
        for r, row in enumerate(new_board):
            for c, player in enumerate(row):
                button = self.query_one(f"#cell-{r}-{c}", Button)
                button.label = player
                button.remove_class("player-X", "player-O")
                if player:
                    button.add_class(f"player-{player}")
    
    async def start_new_game(self):
        """Запускает новую игровую сессию."""
        # Останавливаем старый Kafka listener, если он был
        if self.kafka_listener_task:
            self.kafka_listener_task.cancel()

        self.query_one("#start-screen").display = False
        self.query_one("#game-container").display = True
        
        # Сброс доски
        self.board = [['' for _ in range(3)] for _ in range(3)]
        
        # Создаем кнопки на доске (если они еще не созданы)
        board_grid = self.query_one("#board")
        if not board_grid.children:
            for r in range(3):
                for c in range(3):
                    board_grid.mount(Button("", id=f"cell-{r}-{c}", classes="board-button"))

        self.status_message = "Создание новой игры в Kafka..."
        self.input_locked = True
        
        self.game_id = await self.api_client.create_new_game()

        if self.game_id:
            self.status_message = f"Игра началась! Ваш ход (X)."
            self.input_locked = False
            # Запускаем новый listener для Kafka
            self.kafka_listener_task = self.run_worker(
                listen_for_events(self.game_id, self.kafka_queue),
                name=f"kafka_listener_{self.game_id}"
            )
        else:
            self.status_message = "Ошибка: не удалось создать игру. Проверьте Logic Service."
            self.query_one("#notification").show("[b]Ошибка сети![/b]", duration=10, level="error")
            self.show_start_screen()

    def show_start_screen(self):
        """Показывает стартовый экран и скрывает игру."""
        self.query_one("#start-screen").display = True
        self.query_one("#game-container").display = False
        self.status_message = "Готов к новой игре."

    async def process_kafka_queue(self) -> None:
        """Обрабатывает события из Kafka."""
        while self.is_running:
            event = await self.kafka_queue.get()
            self.handle_kafka_event(event)

    def handle_kafka_event(self, event: dict) -> None:
        """Обновляет UI на основе события из Kafka."""
        event_type = event.get('type')
        logger.info(f"Handling Kafka event: {event_type}")

        if event_type == "MoveMade":
            self.board = event['board']
            next_player = event.get("next_player")
            if next_player == "X":
                self.status_message = "Ваш ход (X)."
                self.input_locked = False
            elif next_player:
                self.status_message = f"Ожидание хода бота ({next_player})..."
                self.input_locked = True
        
        elif event_type == "InvalidMove":
            self.query_one("#notification").show(f"[b]Неверный ход:[/b] {event.get('reason')}", level="error")
            self.input_locked = False
        
        elif event_type == "GameOver":
            self.board = event['final_board']
            self.input_locked = True
            result = event.get('result')
            
            message_map = {
                "X_WIN": "Поздравляем, вы победили! 🎉",
                "O_WIN": "Вы проиграли. Бот оказался сильнее! 🤖",
                "DRAW": "Ничья! 🤝"
            }
            result_message = message_map.get(result, "Игра окончена.")
            self.status_message = result_message

            def after_dialog(play_again: bool):
                if play_again:
                    self.run_worker(self.start_new_game)
                else:
                    self.exit()
            
            self.push_screen(GameOverScreen(result_message), after_dialog)
            
    async def on_button_pressed(self, event: Button.Pressed) -> None:
        """Обработка нажатий на все кнопки."""
        if event.button.id == "start-game-button":
            await self.start_new_game()
            return

        if "cell" in event.button.id:
            if self.input_locked:
                self.query_one("#notification").show("Сейчас не ваш ход или игра окончена.", level="error")
                return
            
            _, r, c = event.button.id.split('-')
            row, col = int(r), int(c)
            
            if self.board[row][col] != '':
                self.query_one("#notification").show("Эта клетка уже занята!", level="error")
                return
            
            self.input_locked = True
            self.status_message = "Отправка вашего хода..."
            
            if self.game_id:
                self.run_worker(
                    self.api_client.send_move(self.game_id, "X", [row, col])
                )

    async def action_quit(self) -> None:
        """Вызывается при нажатии Q."""
        if self.kafka_listener_task and not self.kafka_listener_task.done():
            self.kafka_listener_task.cancel()
        await self.api_client.close()
        self.exit()

if __name__ == "__main__":
    app = TicTacToeApp()
    app.run()