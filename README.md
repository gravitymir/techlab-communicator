# Techlab Communicator

Небольшой real-time мессенджер на Rust. Один бинарник:

- раздаёт веб-интерфейс чата (`public/index.html`) с экраном входа/регистрации;
- держит real-time обмен через **WebSocket** (`/ws`);
- даёт **HTTP API**, чтобы боты / AI-агенты могли писать и читать сообщения.

**Люди** заводят аккаунт (имя + пароль) и входят по токену сессии — либо по
**passkey** (WebAuthn: отпечаток/лицо/PIN, без пароля); **боты** пишут по
API-ключу. Пароли хешируются bcrypt. Passkey — своя минимальная реализация на
чистом Rust (`p256`/`ciborium`/`sha2`), ES256.

Состояние (история, аккаунты, сессии, API-ключи) хранится в памяти и зеркалится
на диск в JSON (`data/*.json`), поэтому переживает рестарт.

## Запуск

```bash
cargo run
# или на другом порту:
PORT=3300 cargo run
# папка со снапшотами (по умолчанию ./data):
DATA_DIR=/var/lib/techlab cargo run
```

Открыть `http://localhost:4000/` в браузере. Веб-UI сам подключается к `/ws`.

### Автозапуск (Windows)

```powershell
cargo build --release
.\install-autostart.ps1            # задача планировщика «Techlab Communicator»: старт при входе, без окна
.\install-autostart.ps1 -Remove    # убрать
```

Задача запускает `run-server.cmd`, который держит сервер живым (перезапуск через 5 с
после любого выхода) и пишет вывод в `data\server.log`. Права администратора не нужны.
Пересборка при работающем автозапуске (exe занят):

```powershell
.\install-autostart.ps1 -Stop      # останавливает и цикл перезапуска, и сервер
cargo build --release
.\install-autostart.ps1 -Start
```

(Один `Stop-ScheduledTask` не помогает: цикл перезапуска отвязан от задачи и сразу поднимет сервер обратно.)

## Каналы и панель фермы

Вкладки сверху: `# общий`, `# ферма` (сюда пишет рендер-ферма), свои каналы — кнопкой «+ канал».
Непрочитанное в других каналах — счётчиком на вкладке. Файлы уходят в открытый канал.
Сообщения ботов без канала попадают в `общий`; при первом запуске с каналами старые
сообщения ботов (`source: "api"`) переносятся в `ферма`.

Вкладка **🛠 Ферма** — живая панель (обновление раз в 5 с): машины (онлайн, что считают,
скорость с/кадр, процессор/память/видеокарта/диск из heartbeat, кнопка **⏸ Пауза / ▶ Работать**),
люди в сети и ролики (прогресс, пачки в работе/очереди/сбои, оценка оставшегося времени).

Пауза хранится по имени машины (`data/paused.json`): агент на паузе остаётся на связи, но
`claim` отвечает `423`; ответ на heartbeat — `{paused}`, так что агент узнаёт о паузе за один
heartbeat. Повторная регистрация под тем же именем заменяет старую запись.

**Люди в сети:** 👥 в шапке — кто сейчас открыт в браузере и с какого устройства
(телефон / компьютер, по User-Agent). Браузеры получают по WebSocket события
`{type: "presence", people: [{name, devices}]}`.

## Файлы прямо в папку «Загрузки»

Каждый файл, присланный в чат (📎, Ctrl+V, перетаскивание), сервер **ещё и кладёт копией в
`Downloads` пользователя, под которым запущен** — на мини-ПК это `C:\Users\gravi\Downloads`.
Скриншот с телефона просто появляется в этой папке; при совпадении имени — `имя (2).png`.
Другая папка — `INBOX_DIR=...`, выключить — пустой `INBOX_DIR=`.

| Метод | Путь | Описание |
|-------|------|----------|
| GET  | `/api/channels` | Список каналов (сессия или `X-Api-Key`). |
| POST | `/api/channels` | Создать канал `{name}` (сессия): 1–32 буквы/цифры/`-`/`_`, регистр не важен. |
| GET  | `/api/messages?channel=…` | История одного канала (без параметра — все). |
| POST | `/api/messages` | `{author, text, channel?}` — бот пишет в канал (создаётся при первом сообщении). |
| GET  | `/api/board` | Всё для панели одним запросом: `{now, agents, jobs}` (сессия или `X-Api-Key`). |

## Обмен файлами (телефон ⇄ компьютер, только локальная сеть)

В чате кнопка 📎: фото, видео, документы любого размера. На компьютере можно вставить
Ctrl+V (скриншот) или перетащить файл в окно. Картинки, видео и аудио показываются прямо
в ленте, у любого файла есть «⬇ Скачать» (русские имена сохраняются). Файлы лежат только
на машине сервера в `data/files/`, в интернет ничего не уходит.

| Метод | Путь | Описание |
|-------|------|----------|
| POST | `/api/chat/upload?name=…&text=…` | Тело — байты файла, `Authorization: Bearer <token>`. Сохраняет файл и публикует сообщение с `file`. |
| GET  | `/api/chat/files/:id?token=…[&download=1]` | Открыть (inline) или скачать файл; токен в query, чтобы работали `<img src>` и ссылки. |

## HTTP API

| Метод | Путь             | Описание                                              |
|-------|------------------|-------------------------------------------------------|
| GET   | `/api/health`    | Проверка живости.                                     |
| POST  | `/api/register`  | Создать аккаунт `{username, password}` → `{token, username}`. |
| POST  | `/api/login`     | Войти `{username, password}` → `{token, username}`.   |
| POST  | `/api/logout`    | Завершить сессию (`Authorization: Bearer <token>`).   |
| GET   | `/api/me`        | Кто я по токену → `{username}` (или 401).             |
| —     | `/api/passkey/*` | Passkeys: `list`, `register/start`+`finish`, `login/start`+`finish`, `delete`. |
| POST  | `/api/keys`      | Выдать новый API-ключ. Ответ: `{ "api_key": "…" }`. Только с машины сервера (localhost), либо `OPEN_KEYS=1`. |
| GET   | `/api/messages`  | Последние сообщения (история) в JSON.                 |
| POST  | `/api/messages`  | Отправить сообщение ботом. Требует заголовок `X-Api-Key`. |
| GET   | `/ws?token=…`    | WebSocket (нужен токен сессии). Клиент шлёт `{text}`, получает поток сообщений. |

Люди пишут через WebSocket после входа (автор берётся из сессии), боты — через
`POST /api/messages` с ключом.

### Пример: бот пишет в чат через curl

```bash
KEY=$(curl -s -X POST http://localhost:4000/api/keys | grep -o '"api_key":"[^"]*"' | cut -d'"' -f4)

curl -X POST http://localhost:4000/api/messages \
  -H "Content-Type: application/json" \
  -H "X-Api-Key: $KEY" \
  -d '{"author":"agent-bot","text":"Привет из скрипта!"}'
```

Сообщение мгновенно появится у всех подключённых браузеров (с меткой `bot`).

### Пример: человек заводит аккаунт через curl

```bash
curl -s -X POST http://localhost:4000/api/register \
  -H "Content-Type: application/json" \
  -d '{"username":"alice","password":"secret1"}'
# → {"token":"…","username":"alice"}
```

Дальше браузер сам подключается к `ws://localhost:4000/ws?token=<token>` и шлёт `{ "text": "…" }`.

## Формат сообщения

```json
{
  "id": "uuid",
  "author": "alice",
  "text": "hello",
  "ts": 1783711199195,
  "source": "web"   // "web" — от залогиненного пользователя, "api" — от бота
}
```

## Координация агентов (машины / боты)

Поверх чата есть «rendezvous»-слой: машины регистрируют присутствие и адрес,
кидают задачи на доску и забирают их, когда свободны. Всё по `X-Api-Key`.
Тяжёлые файлы качаются **напрямую** по адресу из реестра; релей через сервер —
запасной путь.

Пример потока «рендер-ферма» (`$B` — адрес сервера, напр. `http://192.168.1.50:4000`):

```bash
KEY=$(curl -s -X POST $B/api/keys | grep -o '"api_key":"[^"]*"' | cut -d'"' -f4)

# 1. Оба компа регистрируются со своим адресом для прямого подключения
R=$(curl -s -H "X-Api-Key: $KEY" -X POST $B/api/agents/register \
  -H 'Content-Type: application/json' \
  -d '{"name":"render-pc","role":"renderer","address":"192.168.1.50:22"}')
W=$(curl -s -H "X-Api-Key: $KEY" -X POST $B/api/agents/register \
  -H 'Content-Type: application/json' \
  -d '{"name":"laptop","role":"worker","address":"192.168.1.77:22","status":"free"}')

# 2. Рендерер кидает задачу для воркера (адрес подставится из реестра)
RID=$(echo "$R" | grep -o '"agent_id":"[^"]*"' | cut -d'"' -f4)
curl -s -H "X-Api-Key: $KEY" -X POST $B/api/jobs -H 'Content-Type: application/json' \
  -d "{\"title\":\"render 1-500\",\"from_agent\":\"$RID\",\"target_role\":\"worker\",\"payload\":{\"scene\":\"final.blend\"}}"

# 3. Свободный воркер видит открытые задачи и забирает одну
curl -s -H "X-Api-Key: $KEY" "$B/api/jobs?status=open&role=worker"
WID=$(echo "$W" | grep -o '"agent_id":"[^"]*"' | cut -d'"' -f4)
curl -s -H "X-Api-Key: $KEY" -X POST $B/api/jobs/<JOB_ID>/claim \
  -H 'Content-Type: application/json' -d "{\"agent_id\":\"$WID\"}"
#   → в ответе есть from_address рендерера: дальше scp/ssh к нему напрямую

# 4. По завершении
curl -s -H "X-Api-Key: $KEY" -X POST $B/api/jobs/<JOB_ID>/done \
  -H 'Content-Type: application/json' \
  -d "{\"agent_id\":\"$WID\",\"result\":{\"output\":\"render.mp4\"}}"
```

Пока напрямую не достучаться — можно через релей:
`curl -H "X-Api-Key: $KEY" -X POST "$B/api/files?name=scene.blend" --data-binary @scene.blend`
(вернёт `file_id`, положи его в `file_id` задачи), а воркер скачает
`curl -H "X-Api-Key: $KEY" $B/api/files/<file_id> -o scene.blend`.

Агент должен раз в ~10–20с слать `POST /api/agents/heartbeat {agent_id}`, иначе
через `AGENT_TTL_SECS` (30 по умолчанию) он станет `online:false`.

Если агент, взявший задачу, молчит дольше `JOB_LEASE_SECS` (120 по умолчанию) —
упал, уснул, выдернули из сети — задача сама возвращается на доску (`open`) и её
может забрать другой. Проверяется лениво при чтении доски и при `claim`.

## Passkeys

В настройках (⚙, после входа паролем) можно добавить passkey, дальше входить по
нему без пароля. Заходить нужно по `http://localhost:<порт>/` (не `127.0.0.1`).
На `localhost` работает без HTTPS; для входа с телефона по сети понадобится HTTPS.

## Дальше по плану

- Готовый клиент-агент (скрипт/бинарник): heartbeat в фоне, polling+claim, прямое скачивание.
- Комнаты / каналы вместо одного общего чата.
- HTTPS (нужен для passkey с телефона).
- Выдача ключей через аккаунт (сейчас — только с машины сервера).
- Загрузка файлов / изображений.
- Мобильные клиенты — подключаются к тому же `/ws` и HTTP API.
