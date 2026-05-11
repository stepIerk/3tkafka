# Отчет: Как я настраивал и использовал Kafka в проекте "Крестики-нолики"

Здесь я описываю, как по шагам настраивал Apache Kafka для нашего проекта, какие решения принимал и с какими проблемами столкнулся.

---
## 1. Поднял инфраструктуру Kafka с помощью Docker
---

Чтобы не возиться с установкой Kafka и Zookeeper на свою машину, я сразу решил использовать Docker. Создал простой `docker-compose.yml`.

Вот ключевой фрагмент:

```yaml
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "29092:29092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
```

Простыми словами:

-   `KAFKA_ADVERTISED_LISTENERS`: Я объявил два "адреса" для брокера:
    -   `PLAINTEXT://kafka:9092` — для общения *внутри* Docker-сети (например, если бы один сервис был в докере и обращался к другому).
    -   `PLAINTEXT_HOST://localhost:29092` — это то, как Python-скрипты, запущенные локально на моей машине, "достукиваются" до Kafka в контейнере. Я использовал порт `29092`.

-   `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"`: Эту опцию я включил специально для разработки. Она позволяет не создавать топики заранее — продюсер просто отправляет сообщение в несуществующий топик, и Kafka создает его на лету. В продакшене так делать не стоит, но для прототипа — идеально.

---
## 2. Спроектировал два главных топика (Commands и Events)
---

Чтобы разделить логику, мне понадобились два разных по смыслу топика.

-   **Топик `game-commands`**: Для "приказов" системе.
    Я решил, что сообщения здесь будут выглядеть примерно так:

    ```json
    // Пример команды на создание игры
    {
      "type": "CreateGame",
      "game_id": "uuid-goes-here",
      "player_x": "human",
      "player_o": "bot"
    }

    // Пример команды на ход
    {
      "type": "MakeMove",
      "game_id": "uuid-goes-here",
      "player": "X",
      "position": [0, 1]
    }
    ```
    В качестве ключа сообщения я всегда использовал `game_id`. Это нужно, чтобы все команды одной игры попадали в один раздел (partition) и обрабатывались строго по порядку.

-   **Топик `game-events`**: Для "фактов", которые уже произошли.
    Сервисы подписываются на эти события, чтобы обновить свое состояние.

    ```json
    // Пример события "ход сделан"
    {
      "type": "MoveMade",
      "game_id": "uuid-goes-here",
      "player": "X",
      "position": [0, 1],
      "board": [["", "X", ""], ["", "", ""], ["", "", ""]],
      "next_player": "O",
      "move_number": 1
    }
    ```
    Здесь ключ тоже `game_id` по той же причине — чтобы все события одной игры шли по порядку.

---
## 3. Настроил работу с Kafka в сервисах
---

Я использовал библиотеку `aiokafka`, потому что все сервисы асинхронные.

-   **В `logic_service`**:
    Я настроил в нем и продюсера, и консьюмера.
    Консьюмер слушает `game-commands`:

    ```python
    # Пример настройки консьюмера в logic_service/main.py
    kafka_consumer = AIOKafkaConsumer(
        config.GAME_COMMANDS_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id="logic-service-group" # Уникальный ID группы
    )
    ```
    Получив команду, он менял состояние игры и через продюсера отправлял событие в `game-events`.

-   **В `bot_service`**:
    Он просто слушает события и реагирует на них.
    Его консьюмер слушает `game-events`, но я сделал так, чтобы он обрабатывал только нужные ему сообщения:

    ```python
    # Фрагмент логики в bot_service/main.py
    event = json.loads(msg.value)
    if event.get('type') == 'MoveMade' and event.get('next_player') == 'O':
        # ... пора ходить боту ...
        # (отправляем команду MakeMove через продюсера)
    ```

-   **В `history_service`**:
    Этот сервис я сделал максимально простым "журналистом". Он подписывается на `game-events` с собственным `group_id` и сохраняет в базу данных *каждое* сообщение, которое видит. 

---
## 4. Починил важную проблему: "гонку" при запуске
---

В процессе отладки я столкнулся с тем, что TUI выдавал ошибку `404 Not Found`, что обычно и происходт. `logic_service` запускался быстрее, чем был готов Kafka-брокер в Docker. Из-за этого `logic_service` падал на этапе подключения к Kafka, и его веб-сервер запускался "пустым", без эндпоинтов.

Я исправил это. Вот упрощенный код из `logic_service/main.py`:

```python
# Упрощенная логика из функции startup_event
kafka_ready = False
for i in range(5): # Даю 5 попыток
    try:
        # Пытаюсь создать продюсера и подключиться
        kafka_producer = AIOKafkaProducer(...)
        await kafka_producer.start()
        
        # Если получилось - выхожу из цикла
        kafka_ready = True
        break
    except Exception as e:
        # Если нет - жду 5 секунд и пробую снова
        print(f"Не удалось подключиться к Kafka. Попытка {i+1}/5. Пробую снова через 5 сек...")
        await asyncio.sleep(5)

if not kafka_ready:
    raise RuntimeError("Не смог подключиться к Kafka!")
```
Это решило проблему раз и навсегда.

---


## Технологии

- Python 3.11+
- FastAPI + uvicorn
- aiokafka
- textual
- httpx
- aiosqlite
- Docker + docker-compose

## Архитектура

Проект состоит из 4 независимых сервисов, взаимодействующих через Kafka:

- **Logic Service**: Основной сервис, управляющий логикой игры. Принимает команды, валидирует их, обновляет состояние игр и публикует события о результате.
- **Bot Service**: ИИ-игрок, который играет за "O". Он слушает события игры и, когда наступает его очередь, делает ход с помощью Groq API.
- **History Service**: Сервис-архивариус. Он подписывается на все события в системе и сохраняет их в базу данных SQLite для последующего анализа.
- **TUI Frontend**: Пользовательский интерфейс в терминале, написанный на Textual. Позволяет человеку играть за "X" против бота.

## Инструкция по запуску

### 1. Запуск Kafka

Для работы системы необходим запущенный брокер Kafka. Используйте docker-compose для быстрого старта.

```bash
docker-compose up -d
```
Эта команда запустит Kafka и Zookeeper в фоновом режиме.

### 2. Установка зависимостей

Установите все необходимые Python-библиотеки. Рекомендуется использовать виртуальное окружение.

```bash
pip install -r requirements.txt
```

### 3. Настройка переменных окружения

Для работы бота необходимо указать API-ключ для Groq в .env. 
Либо просто убедитесь, что переменная `GROQ_API_KEY` доступна в вашем терминале.

### 4. Запуск сервисов

Каждый сервис должен быть запущен в отдельном терминале из корневой папки проекта.

- **Запуск Logic Service:**
  ```bash
  python -m logic_service.main
  ```

- **Запуск Bot Service:**
  ```bash
  python -m bot_service.main
  ```

- **Запуск History Service:**
  ```bash
  python -m history_service.main
  ```

- **Запуск TUI Frontend:**
  ```bash
  python -m tui_frontend.app
  ```

После запуска всех сервисов, в терминале с TUI Frontend появится интерфейс игры.
