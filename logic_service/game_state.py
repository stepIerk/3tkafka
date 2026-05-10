# logic_service/game_state.py
from typing import Literal, Optional

Player = Literal['X', 'O']
Status = Literal['WAITING', 'IN_PROGRESS', 'FINISHED']
GameResult = Literal['X_WIN', 'O_WIN', 'DRAW']

class GameState:
    """
    Класс для хранения и управления состоянием одной игровой партии.
    """
    def __init__(self, player_x: str, player_o: str):
        self.board = [['' for _ in range(3)] for _ in range(3)]
        self.next_player: Optional[Player] = 'X'
        self.status: Status = 'IN_PROGRESS'
        self.player_x = player_x
        self.player_o = player_o
        self.move_count = 0
        self.winner: Optional[GameResult] = None

    def make_move(self, player: Player, row: int, col: int) -> bool:
        """
        Выполняет ход игрока.
        Проверяет, является ли ход допустимым.
        Если ход успешен, обновляет состояние доски и счетчик ходов.

        Возвращает:
            bool: True, если ход был успешным, иначе False.
        """
        if not (0 <= row < 3 and 0 <= col < 3):
            return False  # Ход за пределами доски
        if self.board[row][col] != '':
            return False  # Ячейка уже занята
        if player != self.next_player:
            return False # Не очередь этого игрока
        if self.status != 'IN_PROGRESS':
            return False # Игра уже завершена

        self.board[row][col] = player
        self.move_count += 1
        self.next_player = 'O' if player == 'X' else 'X'
        
        self.update_game_status()

        return True

    def update_game_status(self):
        """
        Проверяет наличие победителя или ничьей и обновляет статус игры.
        """
        winner_symbol = self._check_winner_symbol()
        
        if winner_symbol:
            self.winner = f"{winner_symbol}_WIN" # type: ignore
            self.status = 'FINISHED'
            self.next_player = None
        elif self.move_count == 9:
            self.winner = 'DRAW'
            self.status = 'FINISHED'
            self.next_player = None

    def _check_winner_symbol(self) -> Optional[Player]:
        """
        Внутренний метод для определения символа победителя ('X' или 'O').
        
        Возвращает:
            Optional[Player]: 'X' или 'O', если есть победитель, иначе None.
        """
        # Проверка по горизонтали и вертикали
        for i in range(3):
            if self.board[i][0] == self.board[i][1] == self.board[i][2] != '':
                return self.board[i][0]
            if self.board[0][i] == self.board[1][i] == self.board[2][i] != '':
                return self.board[0][i]

        # Проверка по диагоналям
        if self.board[0][0] == self.board[1][1] == self.board[2][2] != '':
            return self.board[0][0]
        if self.board[0][2] == self.board[1][1] == self.board[2][0] != '':
            return self.board[0][2]

        return None
