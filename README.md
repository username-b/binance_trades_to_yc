# Binance trades -> Yandex Object Storage

Небольшой самостоятельный проект для загрузки **неагрегированных сделок**
(`trades`, не `aggTrades`) из публичного архива Binance Futures в
Yandex Object Storage.

Данные сохраняются по одной parquet-партиции на день:

```text
raw/trades/symbol=ADAUSDT/date=2026-01-01/data.parquet
```

## Запуск

1. Скопируйте `.env.example` в `.env` и задайте ключи сервисного аккаунта.
2. Измените `config.yaml`.
3. Установите зависимости и запустите загрузчик:

```powershell
python -m pip install -r requirements.txt
python run.py --config config.yaml
```

Уже существующие объекты пропускаются. Для повторной записи используйте
`overwrite: true` в конфигурации.

## Docker

### Построение минутных свечей

В `config.yaml` установите `mode: candles` и задайте `symbols` и `date_range`
(обе даты включительно, UTC). Запуск остаётся тем же:

```powershell
docker build -t binance-trades-to-yc .
docker run --rm --env-file .env binance-trades-to-yc
```

Для отдельной конфигурации можно смонтировать YAML в `/app/config.yaml`.
Контейнер читает сырые сделки из `storage.bucket` и `storage.prefix`.
По умолчанию результат записывается в тот же бакет, по одному файлу на день:

```text
derived/candles_1m/symbol=BTCUSDT/date=2026-11-13/data.parquet
```

`candles.bucket` и `candles.prefix` меняют место записи.
`candles.overwrite: true` заменяет дневную партицию по тому же ключу.
Без него готовый объект сохраняется. `candles.batch_size` задаёт число строк
в пакете. На диске контейнера нужен запас под один исходный дневной Parquet.
Режим свечей обрабатывает весь выбранный диапазон без настроек `sharding`.

Каждая партиция содержит 1 440 минут. Пустые минуты получают нулевые счётчики
и объёмы и NULL в ценах и времени сделок. Отсутствие исходного файла считается
ошибкой. `candles.allow_missing_days: true` разрешает записать такой день
как пустой. Пустой валидный исходный Parquet обрабатывается как день без сделок.

Сырые сделки должны быть отсортированы по `(time, trade_id)` и иметь
возрастающие ID после удаления точных дублей. Конфликтующие записи и нарушение
порядка завершают обработку дня ошибкой. Скачки ID допускаются. Для проверенного
BTCUSDT за 2026-11-13 сырые сделки со скачками ID воспроизвели OHLC, объёмы и
число сделок официальных минутных свечей. `rv_trade` и `price_change_count`
не учитывают переходы между минутами, поэтому их сумма по минутам не включает
межминутные изменения цены.

### Загрузка сырых сделок

```powershell
docker build -t binance-trades-to-yc .
docker run --rm --env-file .env binance-trades-to-yc
```

Файл `.env` исключён из Git и Docker-контекста: ключи не попадают в образ.
На сервер его нужно передать отдельно и оставить доступным только владельцу.

Пример развёртывания на Linux-сервере:

```bash
chmod 600 .env
docker build -t binance-trades-to-yc:latest .
docker run --rm \
  --name binance-trades-to-yc \
  --env-file .env \
  binance-trades-to-yc:latest
```

Для запуска в фоне замените `--rm` на `--restart unless-stopped -d`. Логи:

```bash
docker logs -f binance-trades-to-yc
```

Бакет задаётся в `config.yaml` (`storage.bucket`), а не в `.env`.
Если хотя бы один день завершится ошибкой, контейнер теперь вернёт ненулевой
код выхода. Отсутствующий в архиве день (`404`) считается отсутствием данных,
а не сбоем.

Архив берётся из `data.binance.vision/data/futures/um/daily/trades`.
Это поток отдельных USD-M Futures-сделок. Поле `is_buyer_maker` сохраняется
без изменения.
