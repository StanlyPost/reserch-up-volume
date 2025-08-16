#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
import aiohttp
import json
import logging
from collections import defaultdict, deque
from datetime import datetime, timezone, timedelta
from typing import Deque, Dict, Tuple, List

# ========= НАСТРОЙКИ =========
TELEGRAM_TOKEN = "your token"
TELEGRAM_CHAT_ID = "your chat"

ONLY_USDT = True            # подписываемся только на пары, оканчивающиеся на USDT
BATCH_SIZE = 200            # сколько символов на одно WS-подключение
WINDOW_MIN = 90             # длина окна хранения минутных данных (минут)
REPORT_INTERVAL_MIN = 10    # каждые N минут формировать отчёт
TOP_N = 10                  # максимум монет в отчёте (после фильтра правил сигналов)

# ---- Пороговые значения сигналов ----
IMBALANCE_MIN = 1.20        # минимум соотношение покупок к продажам за 10м
MIN_PRICE_PCT = 0.30        # минимум рост цены за 10м (в %)
MIN_BUY_10M_USDT = 100000   # минимум покупок за 10м (USDT), чтобы отсечь шум
MIN_BASELINE_1M_USDT = 3000 # минимум среднего покупок за 1м (за окно), чтобы не ловить пустышки
MIN_STREAK_CYCLES = 3       # минимум циклов по 10м подряд, чтобы попасть в финальный список

# Binance
BINANCE_REST = "https://api.binance.com"
BINANCE_STREAM = "wss://stream.binance.com:9443/stream"

# ========= ЛОГИ =========
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler("signal_bot.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
log = logging.getLogger("signal_bot")

# ========= ХРАНИЛИЩЕ ДАННЫХ =========
# По символу храним последние WINDOW_MIN минут значений
minute_buy_quote: Dict[str, Deque[float]] = defaultdict(lambda: deque(maxlen=WINDOW_MIN))   # Q = taker buy quote volume
minute_total_quote: Dict[str, Deque[float]] = defaultdict(lambda: deque(maxlen=WINDOW_MIN)) # q = total quote volume
minute_close_price: Dict[str, Deque[float]] = defaultdict(lambda: deque(maxlen=WINDOW_MIN)) # c = close

# Стрики по 10-минутным циклам, когда символ удовлетворяет правилам сигнала
streak_cycles: Dict[str, int] = defaultdict(int)

# Для справки: чтобы красиво форматировать большие числа без запятых
def fmt_num(x: float) -> str:
    return f"{x:,.0f}".replace(",", " ")

async def fetch_usdt_symbols(session: aiohttp.ClientSession) -> List[str]:
    """Получаем список активных символов (USDT если включён фильтр)."""
    url = f"{BINANCE_REST}/api/v3/exchangeInfo"
    async with session.get(url, timeout=30) as r:
        r.raise_for_status()
        data = await r.json()
    symbols = []
    for s in data["symbols"]:
        if s.get("status") == "TRADING":
            sym = s["symbol"]
            if ONLY_USDT:
                if sym.endswith("USDT") and not sym.endswith("BUSDUSDT"):  # страховка от "странных" тикеров
                    symbols.append(sym)
            else:
                symbols.append(sym)
    symbols = sorted(set(symbols))
    log.info(f"Символов для подписки: {len(symbols)}")
    return symbols

def chunked(seq, size):
    for i in range(0, len(seq), size):
        yield seq[i:i+size]

async def ws_consumer(session: aiohttp.ClientSession, symbols: List[str]):
    """
    Потребитель kline_1m по пачке символов.
    Используем combined stream: {symbol}@kline_1m.
    На закрытии свечи (k['x'] == True) записываем Q, q, c.
    """
    streams = "/".join([f"{s.lower()}@kline_1m" for s in symbols])
    url = f"{BINANCE_STREAM}?streams={streams}"
    backoff = 1
    while True:
        try:
            async with session.ws_connect(url, heartbeat=25, timeout=60) as ws:
                log.info(f"WS подключен для {len(symbols)} символов")
                backoff = 1
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        try:
                            payload = json.loads(msg.data)
                            d = payload.get("data", {})
                            if d.get("e") != "kline":
                                continue
                            k = d.get("k", {})
                            if not k or not k.get("x", False):
                                # интересует только закрытие минуты
                                continue
                            sym = d.get("s") or k.get("s")
                            # Поля kline (строки)
                            # "Q": Taker buy quote asset volume
                            # "q": Quote asset volume
                            # "c": Close price
                            Q = float(k.get("Q", 0.0))
                            q = float(k.get("q", 0.0))
                            c = float(k.get("c", 0.0))
                            minute_buy_quote[sym].append(Q)
                            minute_total_quote[sym].append(q)
                            minute_close_price[sym].append(c)
                        except Exception as e:
                            log.debug(f"Ошибка парсинга сообщения: {e}")
                    elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        log.warning(f"WS закрыт/ошибка: {msg.type}")
                        break
        except Exception as e:
            log.warning(f"Проблема WS: {e}; переподключение через {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

def align_next_interval(now: datetime, minutes: int) -> float:
    """Секунды до ближайшей границы N-минутного слота (UTC)."""
    m = (now.minute // minutes) * minutes
    slot_start = now.replace(minute=m, second=0, microsecond=0)
    next_slot = slot_start + timedelta(minutes=minutes)
    return max((next_slot - now).total_seconds(), 0.0)

def compute_10m_metrics(sym: str) -> Tuple[float, float, float, float]:
    """
    Возвращает (buy_10m, sell_10m, imbalance, pct_change_10m)
    Если данных недостаточно — возвращает (0,0,0,0)
    """
    dq_buy = minute_buy_quote.get(sym)
    dq_total = minute_total_quote.get(sym)
    dq_close = minute_close_price.get(sym)
    if not dq_buy or not dq_total or not dq_close:
        return 0.0, 0.0, 0.0, 0.0
    if len(dq_buy) < 10 or len(dq_total) < 10 or len(dq_close) < 11:
        # для цены надо минимум 11 значений (текущее и 10 минут назад)
        return 0.0, 0.0, 0.0, 0.0

    buy_10m = sum(list(dq_buy)[-10:])
    total_10m = sum(list(dq_total)[-10:])
    sell_10m = max(total_10m - buy_10m, 1e-9)
    imbalance = buy_10m / sell_10m

    p_now = dq_close[-1]
    p_10m_ago = dq_close[-11]
    if p_10m_ago > 0:
        pct_change_10m = (p_now - p_10m_ago) / p_10m_ago * 100.0
    else:
        pct_change_10m = 0.0

    return buy_10m, sell_10m, imbalance, pct_change_10m

def avg_1m_buy(sym: str) -> float:
    dq = minute_buy_quote.get(sym)
    if not dq or len(dq) == 0:
        return 0.0
    return sum(dq) / len(dq)

def symbol_passes_rules(sym: str) -> Tuple[bool, dict]:
    """Проверяет правила сигналов для символа и возвращает (ok, metrics_dict)."""
    buy_10m, sell_10m, imbalance, pct = compute_10m_metrics(sym)
    avg1m = avg_1m_buy(sym)
    ok = (
        imbalance >= IMBALANCE_MIN and
        pct >= MIN_PRICE_PCT and
        buy_10m >= MIN_BUY_10M_USDT and
        avg1m >= MIN_BASELINE_1M_USDT
    )
    metrics = {
        "buy_10m": buy_10m,
        "sell_10m": sell_10m,
        "imbalance": imbalance,
        "pct_change_10m": pct,
        "avg1m_buy": avg1m,
    }
    return ok, metrics

def build_report(candidates: List[Tuple[str, dict]], now: datetime) -> str:
    """
    Формирует текст отчёта для Telegram.
    candidates: список (symbol, metrics_dict) после применения MIN_STREAK_CYCLES
    """
    if not candidates:
        return (
            "⚠️ За последние 10 минут не найдено устойчивых лидеров по покупкам.\n"
            f"(Условия: imbalance ≥ {IMBALANCE_MIN:.2f}, рост ≥ {MIN_PRICE_PCT:.2f}%, "
            f"buy_10m ≥ {MIN_BUY_10M_USDT:,} USDT, streak ≥ {MIN_STREAK_CYCLES})"
        ).replace(",", " ")

    header = (
        "🚀 Лидеры устойчивого спроса (каждые 10 мин)\n"
        f"Время: {now.strftime('%Y-%m-%d %H:%M UTC')}\n"
        f"Правила: imbalance ≥ {IMBALANCE_MIN:.2f}, рост ≥ {MIN_PRICE_PCT:.2f}%, "
        f"buy_10m ≥ {MIN_BUY_10M_USDT:,} USDT, streak ≥ {MIN_STREAK_CYCLES}\n"
    ).replace(",", " ")
    lines = [header]

    # Сортируем по комбинации: сначала по стрику (убыв), затем по imbalance (убыв), затем по buy_10m (убыв)
    candidates_sorted = sorted(
        candidates,
        key=lambda x: (streak_cycles.get(x[0], 0), x[1]["imbalance"], x[1]["buy_10m"]),
        reverse=True
    )

    for i, (sym, m) in enumerate(candidates_sorted[:TOP_N], 1):
        cycles = streak_cycles.get(sym, 0)
        mins_in_top = cycles * REPORT_INTERVAL_MIN
        line = (
            f"{i}. <code>{sym}</code> | "
            f"imbalance: {m['imbalance']:.2f}× | "
            f"10м buy: {fmt_num(m['buy_10m'])} USDT | "
            f"рост: {m['pct_change_10m']:.2f}% | "
            f"средн.1м buy: {fmt_num(m['avg1m_buy'])} USDT | "
            f"в топе: <b>{cycles}</b>×({mins_in_top} мин)"
        )
        lines.append(line)

    return "\n".join(lines)

async def send_telegram(session: aiohttp.ClientSession, text: str):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True
    }
    try:
        async with session.post(url, json=payload, timeout=30) as r:
            if r.status != 200:
                body = await r.text()
                log.warning(f"Telegram response {r.status}: {body}")
            else:
                log.info("Сообщение отправлено в Telegram")
    except Exception as e:
        log.error(f"Ошибка отправки в Telegram: {e}")

async def reporter_task(session: aiohttp.ClientSession):
    """Каждые REPORT_INTERVAL_MIN минут формирует кандидатов и отправляет отчёт."""
    while True:
        now = datetime.now(timezone.utc)
        sleep_s = align_next_interval(now, REPORT_INTERVAL_MIN)
        await asyncio.sleep(sleep_s)

        # 1) Определить какие символы прошли правила на текущем срезе
        passed_now = set()
        metrics_now: Dict[str, dict] = {}
        for sym in list(minute_buy_quote.keys()):
            ok, metrics = symbol_passes_rules(sym)
            metrics_now[sym] = metrics
            if ok:
                passed_now.add(sym)

        # 2) Обновить стрики
        for sym in passed_now:
            streak_cycles[sym] = streak_cycles.get(sym, 0) + 1
        for sym in list(streak_cycles.keys()):
            if sym not in passed_now:
                streak_cycles[sym] = 0

        # 3) Отобрать тех, у кого стрик достиг порога
        candidates: List[Tuple[str, dict]] = []
        for sym in passed_now:
            if streak_cycles.get(sym, 0) >= MIN_STREAK_CYCLES:
                candidates.append((sym, metrics_now[sym]))

        # 4) Сформировать и отправить отчёт
        if candidates:
            text = build_report(candidates, datetime.now(timezone.utc))
            await send_telegram(session, text)
        else:
            log.info("Нет кандидатов для отчёта — сообщение не отправляем")

async def main():
    async with aiohttp.ClientSession() as session:
        # 1) получить список символов
        symbols = await fetch_usdt_symbols(session)
        if not symbols:
            log.error("Не нашли ни одного символа для подписки. Завершение.")
            return

        # 2) запустить WS-потребителей по пачкам
        tasks = []
        for batch in chunked(symbols, BATCH_SIZE):
            tasks.append(asyncio.create_task(ws_consumer(session, batch)))

        # 3) запустить отчётчик
        tasks.append(asyncio.create_task(reporter_task(session)))

        log.info("Бот запущен: сбор минутных данных и 10-минутные отчёты.")
        await asyncio.gather(*tasks)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Остановка по Ctrl+C")
