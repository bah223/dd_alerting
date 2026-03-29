# DD Alerting

Система алертинга на базе Datadog Logs API для мониторинга процессинга платежей.

## Возможности

- 🔍 **Polling логов** из Datadog с настраиваемым интервалом
- 📊 **Гибкие правила** алертинга (no traffic, error spike, custom queries)
- 🏢 **Per-merchant настройки** с приоритетами
- 📣 **Мульти-канальные уведомления**: Slack, Telegram, ClickUp
- 💾 **Персистентное хранение** алертов (SQLite)
- 🔄 **Cooldown и rate limiting** для предотвращения спама
- 🌐 **REST API** для управления и интеграций
- 🐳 **Docker-ready** с docker-compose

## Быстрый старт

### 1. Настройка окружения

```powershell
cd dd_alerting

# Копировать конфиг
cp .env.example .env

# Отредактировать .env - добавить ключи
notepad .env
```

Минимально необходимые переменные:
```env
DD_API_KEY=your-datadog-api-key
DD_APP_KEY=your-datadog-app-key
SLACK_BOT_TOKEN=xoxb-your-slack-token  # опционально
```

### 2. Запуск локально

```powershell
# Создать venv
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Установить зависимости
pip install -r requirements.txt

# Запустить
python -m src.main
```

### 3. Запуск в Docker

```powershell
# Собрать и запустить
docker-compose up -d

# Логи
docker-compose logs -f alerting

# Остановить
docker-compose down
```

## Логика мониторинга

### Round-Robin проверка мерчантов

Система проверяет мерчантов **по очереди, каждую минуту по одному**:

```
Минута 1: Проверяем Whitebird
Минута 2: Проверяем Swoosh
Минута 3: Проверяем Pagsmile
Минута 4: Проверяем Whitebird (цикл)
...
```

**При 3 мерчантах:** каждый проверяется раз в 3 минуты.

### Time-based пороги (МСК)

| Период | Время | Порог отсутствия трафика |
|--------|-------|--------------------------|
| День | 09:00 - 21:00 MSK | **5 минут** |
| Ночь | 21:00 - 09:00 MSK | **10 минут** |

### Мерчанты на контроле

| Merchant | SA ID | Статус |
|----------|-------|--------|
| Whitebird | SA235091334280921088 | Critical |
| Swoosh | SA254116064560300032 | Critical |
| Pagsmile | SA257439978464100352 | Critical |

## Debug Mode (Отладка)

Для тестирования системы и проверки доставки уведомлений включите debug mode:

```env
DEBUG_MODE=true
HEARTBEAT_INTERVAL_SECONDS=300  # каждые 5 минут
```

**Что происходит при запуске:**
1. ✅ Проверка доступности Datadog API
2. 📣 Отправка startup notification во ВСЕ каналы (Slack, Telegram)
3. 💓 Запуск heartbeat job (если debug mode включён)
4. 🔄 Запуск round-robin проверки мерчантов

**Startup notification:**
```
🚀 DD Alerting Service Started

⏰ Time: 2026-03-19 15:30:00 MSK
📡 Datadog API: ✅ Connected
🌓 Period: DAY (09:00-21:00 = day)

👥 Merchants on watch (3):
  • Whitebird: SA235091334280921088 (threshold: 5m)
  • Swoosh: SA254116064560300032 (threshold: 5m)
  • Pagsmile: SA257439978464100352 (threshold: 5m)

⏱️ Check interval: 60s (round-robin)
🔄 Full cycle: 180s
🔧 Debug mode: ON

_Thresholds: Day 5min, Night 10min_
```

**Heartbeat (каждые N секунд):**
```
💓 Heartbeat - Service OK

⏰ 2026-03-19 15:35:00 MSK
🌓 Period: DAY (threshold: 5min)

👥 Merchants (last 5 min):
  ✅ Whitebird
  ✅ Swoosh
  ⚠️ Pagsmile

📊 Alerts (last hour): 1
🔄 Next check in: 60s

_Next heartbeat in 300s_
```

**Alert (No Traffic):**
```
🚨 No Traffic: Pagsmile

No traffic detected for Pagsmile

• SA ID: SA257439978464100352
• Period: Day (15:42 MSK)
• Threshold: 5m
• Query: @sa_id:SA257439978464100352

_No logs found in the last 5m_
```

### Datadog API Limits

| API | Rate Limit | Наш расход |
|-----|------------|------------|
| Logs Search API | 300 req/hour | ~60-70/hour (3 merchants + heartbeat) |
| Logs List API | 3600 req/hour | - |

60 проверок/час (1/мин) + heartbeat запросы — укладываемся с запасом 4x.

## Конфигурация

### Правила (rules_config/rules.yaml)

```yaml
rules:
  - id: my_rule
    name: My Alert Rule
    type: no_traffic          # no_traffic, error_spike, specific_error, custom_query
    enabled: true
    timeframe: 15m            # 5m, 15m, 30m, 1h
    threshold: 0              # для error_spike
    error_patterns:           # для specific_error
      - "error pattern"
    query: "custom query"     # для custom_query
    notify:
      - slack
      - telegram
    severity: warning         # critical, warning, info
    cooldown_minutes: 15
```

### Мерчанты (rules_config/merchants.yaml)

```yaml
merchants:
  - sa_id: SA254116064560300032
    name: "My Merchant"
    priority: critical        # critical, high, normal, low
    enabled: true
    
    alerts:
      - type: no_traffic
        timeframe: 10m
        notify:
          - "@slack-#critical"
          - telegram
    
    notify_default:
      - slack
    
    tags:
      - vip
```

## API Endpoints

| Метод | Endpoint | Описание |
|-------|----------|----------|
| GET | `/health` | Health check |
| GET | `/alerts` | Список активных алертов |
| GET | `/alerts/{id}` | Получить алерт |
| PATCH | `/alerts/{id}` | Обновить статус |
| POST | `/alerts/{id}/acknowledge` | Acknowledge алерт |
| POST | `/alerts/{id}/resolve` | Resolve алерт |
| POST | `/check/traffic` | Проверить трафик SA |
| POST | `/run/rules` | Запустить правила вручную |
| POST | `/test/notification` | Тест уведомления |
| GET | `/stats` | Статистика |
| GET | `/merchants` | Список мерчантов |

### Примеры

```powershell
# Health check
curl http://localhost:8000/health

# Список алертов
curl http://localhost:8000/alerts

# Проверить трафик
curl -X POST http://localhost:8000/check/traffic `
  -H "Content-Type: application/json" `
  -d '{"sa_id": "SA254116064560300032", "timeframe_minutes": 15}'

# Тест Slack
curl -X POST http://localhost:8000/test/notification `
  -H "Content-Type: application/json" `
  -d '{"channel": "slack", "message": "Test alert"}'

# Запустить правила
curl -X POST http://localhost:8000/run/rules
```

## Типы правил

### no_traffic
Алерт когда нет логов по SA за указанный период.

```yaml
- type: no_traffic
  sa_id: SA254116064560300032
  timeframe: 15m
```

### error_spike
Алерт когда количество ошибок превышает порог.

```yaml
- type: error_spike
  threshold: 10
  timeframe: 15m
```

### specific_error
Алерт на конкретные паттерны ошибок.

```yaml
- type: specific_error
  error_patterns:
    - "timeout"
    - "connection refused"
  threshold: 1
  timeframe: 5m
```

### custom_query
Алерт по произвольному Datadog query.

```yaml
- type: custom_query
  query: 'service:payment-gateway "failed to process"'
  threshold: 5
  timeframe: 15m
```

## Уведомления

### Slack
```env
SLACK_BOT_TOKEN=xoxb-xxx
SLACK_CHANNEL_DEFAULT=#alerts
```

В rules можно указать канал: `@slack-#specific-channel`

### Telegram
```env
TELEGRAM_BOT_TOKEN=xxx
TELEGRAM_CHAT_ID=xxx
```

### ClickUp
```env
CLICKUP_API_TOKEN=xxx
CLICKUP_LIST_ID=xxx
```

Создаёт задачу в ClickUp при алерте.

## Структура проекта

```
dd_alerting/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── .env.example
│
├── src/
│   ├── main.py              # Entry point
│   ├── config.py            # Settings
│   ├── config_loader.py     # YAML loader
│   │
│   ├── core/
│   │   ├── poller.py        # Datadog Logs API
│   │   ├── analyzer.py      # Rule engine
│   │   └── alerter.py       # Notification dispatcher
│   │
│   ├── models/
│   │   ├── alert.py
│   │   ├── rule.py
│   │   └── merchant.py
│   │
│   ├── notifications/
│   │   ├── slack.py
│   │   ├── telegram.py
│   │   └── clickup.py
│   │
│   ├── storage/
│   │   ├── database.py      # SQLite/PostgreSQL
│   │   └── cache.py         # Redis/in-memory
│   │
│   └── api/
│       └── app.py           # FastAPI
│
└── rules_config/
    ├── rules.yaml
    └── merchants.yaml
```

## Troubleshooting

| Проблема | Решение |
|----------|---------|
| 403 от Datadog | Проверить DD_API_KEY и DD_APP_KEY |
| Нет уведомлений | Проверить токены Slack/Telegram |
| База не создаётся | Проверить права на папку data/ |
| Redis connection error | Нормально, используется in-memory cache |

## Roadmap

- [ ] Web UI dashboard
- [ ] Grafana integration
- [ ] Custom webhooks
- [ ] Alert aggregation
- [ ] Scheduled reports
