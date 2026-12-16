# -*- coding: utf-8 -*-
"""
Telegram-бот, который отправляет сообщения пользователя в бесплатный ИИ
(Pollinations.ai, без API-ключа) и отвечает тем, что ИИ написал.

Telegram у многих провайдеров заблокирован, поэтому бот умеет сам искать
рабочий бесплатный HTTP-прокси и ходить через него.

Запуск:  py bot.py
Остановка: Ctrl+C
"""

import base64
import csv
import json
import os
import random
import socket
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ------------------------- НАСТРОЙКИ -------------------------

# На хостинге токен кладётся в переменную окружения TG_TOKEN (секрет GitHub).
# Локально: установи переменную окружения TG_TOKEN или впиши токен в кавычки.
TOKEN = os.environ.get("TG_TOKEN", "")

AI_URL = "https://text.pollinations.ai/openai"   # бесплатный ИИ, без ключа (запасной)
MODEL = "openai"                                # openai / mistral / llama

# --- Ключ Pollinations (снимает лимит 1 ответ/45 сек, открывает лучшие модели) ---
POLL_KEY = os.environ.get("POLLINATIONS_API_KEY", "")
POLL_URL = "https://gen.pollinations.ai/v1/chat/completions"
# Модели через запятую — пробуются по очереди, пока не получится ответ.
# Только БЕСПЛАТНЫЕ (zero-price) модели: у ключа бюджет 0, платные не пройдут.
# Порядок по скорости: nemotron ~7-10 сек, minimax ~40 сек, mistral ~50-90 сек.
POLL_MODELS = os.environ.get(
    "AI_MODEL",
    "community/YoannDev90/vercel-nemotron-3.5-lightning:free,"
    "community/scriptsnsenses-sys/minimax-m3.1-flash-free,"
    "community/Saauf/mistral-large-4")
MAX_HISTORY = 10                                # сколько прошлых реплик помним на чат
MAX_TOKENS = 1500                               # максимум символов ответа ИИ
SPLIT_LIMIT = 4000                              # длинные ответы режем на части
AI_COOLDOWN = 45                                # бесплатный лимит: 1 ответ в 45 секунд на IP

# --- Журнал сообщений ---
# Куда писать логи. На хостинге файл появится на сервере (у Render он
# стирается при перезаливке кода — надёжнее смотреть в ADMIN_CHAT_ID).
LOG_DIR = os.environ.get("LOG_DIR", "logs")
LOG_FILE = os.path.join(LOG_DIR, "messages.csv")
# Журнал сообщений (user_id, username, текст) хранится в ОТДЕЛЬНОМ
# приватном репозитории — основной репозиторий публичный, и данные
# пользователей там видеть не должны. Статистика (только числа) —
# в основном репозитории.
JOURNAL_REPO = os.environ.get(
    "JOURNAL_REPO", "Unloved-King/ai-tg-bot-journal")
# Если указать свой user_id в Telegram, каждое сообщение пользователя
# будет продублировано тебе в личку — удобно смотреть с телефона.
ADMIN_CHAT_ID = os.environ.get("ADMIN_CHAT_ID", "5035103152")

API = f"https://api.telegram.org/bot{TOKEN}"

SYSTEM_PROMPT = (
    "Ты — полезный Telegram-бот. Отвечай на русском языке (или на языке "
    "пользователя), кратко и по делу. Если пользователь просит код — давай код."
)

# ------------------- ПРОКСИ (Telegram заблокирован) -------------------

# Если api.telegram.org недоступен напрямую, бот ищет бесплатный
# HTTP-прокси и ходит через него. Прокси проверяется по-настоящему
# (полный запрос к Telegram), а не только открытием порта.
PROXY_SOURCES = [
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
    "https://api.proxyscrape.com/v2/?request=getproxies&protocol=http&timeout=5000",
    "https://www.proxy-list.download/api/v1/get?type=http",
]
DIRECT_TIMEOUT = 8          # таймаут попытки подключения напрямую
LONG_TIMEOUT = 25           # таймаут long-polling getUpdates
POLL_SECONDS = 15           # на сколько секунд Telegram держит запрос (короче = стабильнее)
PROXY_REFRESH = 300         # как часто обновлять список прокси (сек)

_lock = threading.Lock()
_proxy = None               # текущий прокси ("http://ip:port") или None = напрямую
_direct_checked = False
_direct_available = False
_direct_fails = 0           # сколько сбоев прямого подключения подряд

# Что сейчас делает бот — печатается в лог GitHub каждые 15 секунд,
# чтобы всегда было видно, где он застрял.
_status = {"stage": "старт", "long": True, "offset": 0}


def _heartbeat() -> None:
    while True:
        time.sleep(15)
        print(f"[проверка] этап={_status['stage']}, "
              f"режим={'long' if _status['long'] else 'short'}, "
              f"прокси={_proxy}, сбои={_direct_fails}, "
              f"offset={_status['offset']}", flush=True)
_pool: list = []
_pool_built_at = 0.0
_good: list = []            # уже проверенные рабочие прокси (запас)

# Рейтинг прокси: какие адреса реально работали — сохраняется
# (локально и в репозитории logs/proxies.json), чтобы при следующем
# поиске идти сразу по проверенному списку, а не перебирать сотни адресов.
PROXY_TOP_FILE = os.path.join(LOG_DIR, "proxies.json")
_proxy_top: dict = {}       # "http://ip:port" -> {"ok": N, "fail": M}
_proxy_top_dirty = False
_proxy_top_saved_at = 0.0


def _fetch(url: str, timeout: int = 20) -> str:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode("utf-8", "ignore")
    except Exception:
        return ""


def _load_pool() -> list:
    """Скачивает списки бесплатных прокси и перемешивает их."""
    global _pool, _pool_built_at
    now = time.time()
    if _pool and now - _pool_built_at < PROXY_REFRESH:
        return _pool
    found = set()
    for src in PROXY_SOURCES:
        for line in _fetch(src).replace(",", "\n").splitlines():
            line = line.strip()
            parts = line.split(":")
            if len(parts) == 2 and parts[0].count(".") == 3 and parts[1].isdigit():
                found.add(f"http://{line}")
    _pool = list(found)
    random.shuffle(_pool)
    _pool_built_at = now
    print(f"Список прокси обновлён: {len(_pool)} шт.")
    return _pool


def _connect_test(proxy: str) -> bool:
    """Быстрая проверка: пропускает ли прокси соединение к Telegram."""
    host, port = proxy.replace("http://", "").split(":")
    try:
        s = socket.create_connection((host, int(port)), timeout=5)
        s.settimeout(7)
        s.sendall(b"CONNECT api.telegram.org:443 HTTP/1.1\r\n"
                  b"Host: api.telegram.org\r\n\r\n")
        head = s.recv(200).split(b"\r\n")[0]
        s.close()
        return b" 200" in head
    except Exception:
        return False


def _real_test(proxy: str) -> bool:
    """Полная проверка: реально ли забираются сообщения через прокси.

    Используется getUpdates с timeout=0 — он возвращается мгновенно,
    но проходит весь путь «прокси -> Telegram -> обратно».
    """
    try:
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
        body = json.dumps({"timeout": 0, "limit": 1}).encode()
        req = urllib.request.Request(f"{API}/getUpdates", data=body,
                                     headers={"Content-Type": "application/json"})
        with opener.open(req, timeout=12) as r:
            return json.loads(r.read().decode("utf-8")).get("ok") is True
    except Exception:
        return False


def _find_proxy() -> str | None:
    """Ищет рабочий прокси. Порядок такой, как ты просил — по списку:
    1) рейтинг из репозитория (самые надёжные сверху);
    2) уже проверенные в этой сессии;
    3) перебор свежих списков — только если рейтинг не помог."""
    global _good
    with _lock:
        # 1) рейтинг: сначала проверяем лучших по порядку (параллельно)
        ranked = [p for p in sorted(_proxy_top, key=_proxy_score, reverse=True)
                  if _proxy_top[p].get("ok", 0) > 0]
        if ranked:
            batch = ranked[:20]
            print(f"Иду по рейтингу прокси (в списке {len(ranked)}), "
                  f"проверяю топ-{len(batch)}...", flush=True)
            with ThreadPoolExecutor(max_workers=20) as ex:
                results = list(ex.map(_real_test, batch))
            for p, ok in zip(batch, results):
                if ok:
                    proxy_record(p, True)
                    print(f"Рабочий прокси из рейтинга: {p} "
                          f"(успехов {_proxy_top.get(p, {}).get('ok', 0)})",
                          flush=True)
                    return p
                proxy_record(p, False)
            print("Рейтинг не помог — иду дальше.", flush=True)

        # 2) уже проверенные в этой сессии
        while _good:
            p = _good.pop(0)
            if _real_test(p):
                print(f"Использую прокси из запаса: {p}")
                return p

        # 3) последний шанс — перебор свежих списков
        pool = _load_pool()
        batch = pool[:400]
        passed = []
        with ThreadPoolExecutor(max_workers=60) as ex:
            for proxy, ok in zip(batch, ex.map(_connect_test, batch)):
                if ok:
                    passed.append(proxy)
        print(f"Порт открыли {len(passed)} прокси, проверяю на Telegram...")

        found = []
        for p in passed[:30]:
            if _real_test(p):
                found.append(p)
                if len(found) >= 5:
                    break
        if found:
            _good = found[1:]
            for p in found:
                proxy_record(p, True)
            print(f"Рабочий прокси найден: {found[0]} (в запасе ещё {len(_good)})")
            return found[0]
    print("Рабочий прокси не найден.")
    return None


def _opener(proxy: str | None):
    """Opener для запроса: через прокси или напрямую (без системных прокси)."""
    if proxy:
        return urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


# ----------------------------------------------------------------------


def api(method: str, attempts: int = 4, **params) -> dict:
    """Вызов метода Telegram API. При недоступности — ищет прокси и повторяет."""
    global _proxy, _direct_checked, _direct_available, _direct_fails
    data = json.dumps(params).encode("utf-8")
    last_error = None

    for attempt in range(attempts):
        # прямое подключение стабильно не работает — ищем прокси.
        # Один единичный сбой сети НЕ должен отправлять бота в долгий
        # поиск прокси: для этого нужно 3 сбоя подряд.
        if _proxy is None and _direct_fails >= 3:
            _proxy = _find_proxy()
            if _proxy is None:
                time.sleep(5)
                _direct_fails = 0   # попробуем прямое соединение снова
                continue

        # getUpdates держит соединение несколько секунд — клиентский таймаут
        # обязан быть больше, иначе бот примет обычное ожидание за обрыв
        # и уйдёт в бессмысленный поиск прокси.
        poll = params.get("timeout")
        timeout = (int(poll) + 10) if poll is not None else 30
        req = urllib.request.Request(
            f"{API}/{method}",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        t0 = time.time()
        print(f"→ {method} (таймаут {timeout}с)", flush=True)
        try:
            with _opener(_proxy).open(req, timeout=timeout) as resp:
                if _proxy is None:
                    _direct_checked = _direct_available = True
                    _direct_fails = 0
                else:
                    proxy_record(_proxy, True)
                result = json.loads(resp.read().decode("utf-8"))
                print(f"← {method} за {time.time() - t0:.1f}с", flush=True)
                return result
        except urllib.error.HTTPError as e:
            # Telegram ответил — это не сетевая проблема, дальше не повторяем
            body = e.read().decode("utf-8", "ignore")
            raise RuntimeError(f"Telegram API HTTP {e.code}: {body[:200]}")
        except Exception as e:
            last_error = e
            print(f"← {method} НЕ вышел за {time.time() - t0:.1f}с: {e}",
                  flush=True)
            if _proxy:
                proxy_record(_proxy, False)
                print(f"Прокси { _proxy } отвалился: {e} — ищу новый")
                _proxy = None
            else:
                _direct_fails += 1
                _direct_checked = True
                _direct_available = _direct_fails < 3
                print(f"Telegram напрямую недоступен ({e}), "
                      f"сбой {_direct_fails}/3 — жду и повторю")
            time.sleep(2)

    raise RuntimeError(f"нет связи с Telegram: {last_error}")


def send_text(chat_id: int, text: str) -> None:
    """Отправка текста с разбивкой на части (лимит Telegram — 4096 символов)."""
    text = text or "(пустой ответ)"
    chunks = [text[i:i + SPLIT_LIMIT] for i in range(0, len(text), SPLIT_LIMIT)]
    for chunk in chunks:
        try:
            api("sendMessage", chat_id=chat_id, text=chunk)
        except Exception as e:
            print("sendMessage error:", e)


# ------------------- СТАТИСТИКА ЗАПРОСОВ -------------------

# На сервере файлы стираются при каждом запуске, поэтому статистика
# хранится в самом репозитории (logs/stats.json) и подгружается при старте.
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")
GITHUB_REPOSITORY = os.environ.get("GITHUB_REPOSITORY", "")
# Токен для ЧУЖИХ репозиториев (журнал): автоматический GITHUB_TOKEN
# действует только внутри своего репозитория, поэтому для записи журнала
# в приватный репозиторий нужен отдельный токен (секрет JOURNAL_TOKEN).
JOURNAL_TOKEN = os.environ.get("JOURNAL_TOKEN", "")
STATS_FILE = os.path.join(LOG_DIR, "stats.json")


def _period_keys() -> tuple:
    now = datetime.now()
    iso = now.isocalendar()
    return (now.strftime("%Y-%m-%d"),
            f"{iso[0]}-W{iso[1]:02d}",
            now.strftime("%Y-%m"))


def _load_stats() -> dict:
    try:
        with open(STATS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        data = {}
    for key in ("day", "week", "month"):
        data.setdefault(key, {})
    data.setdefault("all", 0)
    return data


def _gh_request(path: str, payload: dict | None = None,
                repo: str | None = None):
    """GET (payload=None) или PUT файла в репозиторий через GitHub API.

    По умолчанию — основной репозиторий; передачей repo можно писать
    в другой (например, приватный репозиторий журнала).
    """
    if not (GITHUB_TOKEN and GITHUB_REPOSITORY):
        return None
    target = repo or GITHUB_REPOSITORY
    # для чужого репозитория (журнал) нужен свой токен
    token = (JOURNAL_TOKEN or GITHUB_TOKEN) if target != GITHUB_REPOSITORY \
        else GITHUB_TOKEN
    url = f"https://api.github.com/repos/{target}/contents/{path}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "tg-bot",
        "Content-Type": "application/json",
    }
    try:
        if payload is None:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read().decode("utf-8", "ignore"))
        req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                     headers=headers, method="PUT")
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.loads(r.read().decode("utf-8", "ignore") or "{}")
    except Exception as e:
        print(f"GitHub API {path}: {e}")
        return None


def _download(path: str, repo: str | None = None) -> bytes | None:
    info = _gh_request(path, repo=repo)
    if not info or "content" not in info:
        return None
    try:
        return base64.b64decode(info["content"])
    except Exception:
        return None


def _upload(path: str, blob: bytes, message: str,
            repo: str | None = None) -> None:
    info = _gh_request(path, repo=repo)
    payload = {"message": message,
               "content": base64.b64encode(blob).decode()}
    if isinstance(info, dict) and info.get("sha"):
        payload["sha"] = info["sha"]
    _gh_request(path, payload, repo=repo)


def init_storage() -> None:
    """Подтягивает накопленную статистику и журнал из репозитория."""
    if not GITHUB_TOKEN:
        return
    os.makedirs(LOG_DIR, exist_ok=True)
    stats_blob = _download("logs/stats.json")
    if stats_blob and not os.path.exists(STATS_FILE):
        with open(STATS_FILE, "wb") as f:
            f.write(stats_blob)
        print("Статистика загружена из репозитория")
    csv_blob = _download("logs/messages.csv", repo=JOURNAL_REPO)
    if csv_blob and not os.path.exists(LOG_FILE):
        with open(LOG_FILE, "wb") as f:
            f.write(csv_blob)
        print("Журнал сообщений загружен из приватного репозитория")


def _save_stats(stats: dict) -> None:
    os.makedirs(LOG_DIR, exist_ok=True)
    blob = json.dumps(stats, ensure_ascii=False, indent=1).encode("utf-8")
    with open(STATS_FILE, "wb") as f:
        f.write(blob)
    if GITHUB_TOKEN:
        _upload("logs/stats.json", blob, "stats: update")
        if os.path.exists(LOG_FILE):
            with open(LOG_FILE, "rb") as f:
                _upload("logs/messages.csv", f.read(), "log: update",
                        repo=JOURNAL_REPO)


def stats_report() -> str:
    s = _load_stats()
    day, week, month = _period_keys()
    return ("📊 Статистика запросов\n"
            f"за день: {s['day'].get(day, 0)}\n"
            f"за неделю: {s['week'].get(week, 0)}\n"
            f"за месяц: {s['month'].get(month, 0)}\n"
            f"за всё время: {s['all']}")


# ------------------- ТОП ПРОКСИ -------------------

def _proxy_score(proxy: str) -> int:
    """Рейтинг прокси: успехи минус неудачи (чем выше — тем лучше)."""
    rec = _proxy_top.get(proxy, {})
    return rec.get("ok", 0) - rec.get("fail", 0)


def proxy_record(proxy: str, success: bool) -> None:
    """Записывает результат работы прокси в рейтинг.

    Баллы считаются так, чтобы мёртвый адрес быстро уходил вниз:
    успех даёт +1, но не выше потолка 100; неудача делит баллы пополам.
    """
    global _proxy_top_dirty, _proxy_top_saved_at
    if not proxy:
        return
    rec = _proxy_top.setdefault(proxy, {"ok": 0, "fail": 0})
    if success:
        rec["ok"] = min(rec.get("ok", 0) + 1, 100)   # потолок 100
    else:
        rec["ok"] = rec.get("ok", 0) // 2            # неудача режет баллы вдвое
        rec["fail"] = rec.get("fail", 0) + 1
    # совсем неудачные адреса выкидываем, чтобы не мусорить в списке
    if rec.get("fail", 0) >= 5 and rec.get("ok", 0) == 0:
        _proxy_top.pop(proxy, None)
    # держим список компактным: максимум 60 адресов, худшие удаляются
    if len(_proxy_top) > 60:
        for p in sorted(_proxy_top, key=_proxy_score)[:len(_proxy_top) - 60]:
            _proxy_top.pop(p, None)
    _proxy_top_dirty = True
    # в репозиторий пишем не чаще раза в 10 минут (лимиты GitHub)
    if time.time() - _proxy_top_saved_at > 600:
        proxy_top_save()


def proxy_top_save() -> None:
    """Сохраняет рейтинг прокси локально и в репозиторий."""
    global _proxy_top_dirty, _proxy_top_saved_at
    if not _proxy_top_dirty:
        return
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        blob = json.dumps(_proxy_top, ensure_ascii=False, indent=1).encode("utf-8")
        with open(PROXY_TOP_FILE, "wb") as f:
            f.write(blob)
        if GITHUB_TOKEN:
            _upload("logs/proxies.json", blob, "proxies: rating update")
        _proxy_top_dirty = False
        _proxy_top_saved_at = time.time()
        print(f"Рейтинг прокси сохранён ({len(_proxy_top)} шт.)", flush=True)
    except Exception as e:
        print("не удалось сохранить рейтинг прокси:", e)


def proxy_top_load() -> None:
    """Загружает рейтинг прокси: сначала локальный файл, потом репозиторий."""
    global _proxy_top
    try:
        if os.path.exists(PROXY_TOP_FILE):
            with open(PROXY_TOP_FILE, "r", encoding="utf-8") as f:
                _proxy_top = json.load(f)
        elif GITHUB_TOKEN:
            blob = _download("logs/proxies.json")
            if blob:
                _proxy_top = json.loads(blob.decode("utf-8"))
                os.makedirs(LOG_DIR, exist_ok=True)
                with open(PROXY_TOP_FILE, "wb") as f:
                    f.write(blob)
        if _proxy_top:
            best = sorted(_proxy_top, key=_proxy_score, reverse=True)[:3]
            print("Топ прокси загружен: " + ", ".join(
                f"{p} (успехов {_proxy_top[p].get('ok', 0)})" for p in best),
                flush=True)
    except Exception as e:
        print("ошибка загрузки рейтинга прокси:", e)


# ---------------------------------------------------------------


def log_message(user: dict, text: str) -> None:
    """Записывает входящее сообщение в CSV-журнал (и дублирует админу).

    Важно: Bot API Telegram НЕ отдаёт IP адреса пользователей — их узнать
    нельзя. Хранятся только user_id, username и имя.
    """
    row = [
        time.strftime("%Y-%m-%d %H:%M:%S"),
        user.get("id", ""),
        "@" + (user.get("username") or ""),
        (user.get("first_name") or "") + " " + (user.get("last_name") or ""),
        text.replace("\n", " ")[:500],
    ]
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        new = not os.path.exists(LOG_FILE)
        with open(LOG_FILE, "a", encoding="utf-8-sig", newline="") as f:
            writer = csv.writer(f)
            if new:
                writer.writerow(["время", "user_id", "username", "имя", "текст"])
            writer.writerow(row)
    except Exception as e:
        print("ошибка журнала:", e)

    # счётчик запросов: день / неделя / месяц / всё время
    try:
        stats = _load_stats()
        day, week, month = _period_keys()
        stats["day"][day] = stats["day"].get(day, 0) + 1
        stats["week"][week] = stats["week"].get(week, 0) + 1
        stats["month"][month] = stats["month"].get(month, 0) + 1
        stats["all"] = stats.get("all", 0) + 1
        _save_stats(stats)
    except Exception as e:
        print("ошибка статистики:", e)


def _pollinations_keyed(messages: list) -> str:
    """Запрос к Pollinations с API-ключом (gen.pollinations.ai).

    Ключ снимает лимит «1 ответ в 45 секунд» и открывает нормальные
    модели. Если модель из списка не ответила — пробуем следующую.
    """
    body = json.dumps({
        "model": POLL_MODELS,   # список через запятую: пробуем по очереди
        "messages": messages,
        "max_tokens": MAX_TOKENS,
    }).encode("utf-8")
    req = urllib.request.Request(
        POLL_URL,
        data=body,
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {POLL_KEY}"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=120) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    text = payload["choices"][0]["message"].get("content", "")
    if not text:
        raise RuntimeError("Pollinations вернул пустой ответ")
    text = text.strip()
    # Pollinations присылает тексты ошибок как обычный ответ (HTTP 200) —
    # иначе пользователь увидит вместо ответа ИИ сообщение про бюджет.
    error_marks = ("too little budget", "insufficient balance",
                   "KEY_BUDGET", "not available to this account",
                   "quest balance")
    if any(m.lower() in text.lower() for m in error_marks):
        raise RuntimeError(f"ошибка Pollinations: {text[:150]}")
    return text


def call_ai(messages: list) -> str:
    """Ответ ИИ: сначала Pollinations с ключом, при сбое — без ключа."""
    if POLL_KEY:
        try:
            return _pollinations_keyed(messages)
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "ignore")[:200]
            print(f"Pollinations(key) HTTP {e.code}: {detail} "
                  "— переключаюсь на бесплатный режим")
            if e.code in (402, 429):   # лимит/баланс — чуть ждём и повторяем
                time.sleep(20)
                try:
                    return _pollinations_keyed(messages)
                except Exception as e2:
                    print("Повтор с ключом не вышел:", e2)
        except Exception as e:
            print(f"Pollinations с ключом недоступен ({e}) "
                  "— переключаюсь на бесплатный режим")
    return _pollinations(messages)


def _pollinations(messages: list) -> str:
    """Бесплатный ИИ без ключа. Возвращает текст ответа.

    Бесплатный тариф даёт 1 ответ в 45 секунд на IP,
    поэтому при ошибке 402 делаем паузу и повторяем запрос.
    """
    body = json.dumps({
        "model": MODEL,
        "messages": messages,
        "max_tokens": MAX_TOKENS,
    }).encode("utf-8")

    last_error = "неизвестная ошибка"
    for attempt in range(3):
        req = urllib.request.Request(
            AI_URL,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            content = payload["choices"][0]["message"].get("content", "")
            if content:
                return content.strip()
            last_error = "пустой ответ от ИИ"
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "ignore")
            last_error = f"HTTP {e.code}: {raw[:200]}"
            if e.code == 402:  # лимит бесплатного тарифа — ждём и повторяем
                print("Лимит ИИ, жду 45 сек...")
                time.sleep(AI_COOLDOWN + 2)
                continue
            break
        except Exception as e:
            last_error = str(e)
            break

    raise RuntimeError(last_error)


def split_history(hist: list) -> list:
    """История чата -> сообщения для ИИ (с системной подсказкой)."""
    msgs = [{"role": "system", "content": SYSTEM_PROMPT}]
    msgs.extend(hist[-MAX_HISTORY:])
    return msgs


class _HealthHandler(BaseHTTPRequestHandler):
    """Минимальный веб-сервер: хостинг и мониторы пингуют его,
    чтобы сервис не засыпал во сне."""

    def do_GET(self):
        body = b"bot is running"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.do_GET()

    def log_message(self, *args):
        pass


def start_health_server() -> None:
    port = int(os.environ.get("PORT", "8000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), _HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"Health-check сервер на порту {port}")


def main() -> None:
    history: dict[int, list] = {}
    offset = 0
    start_health_server()
    init_storage()
    proxy_top_load()
    threading.Thread(target=_heartbeat, daemon=True).start()
    t0 = time.time()
    try:
        ip = socket.gethostbyname("api.telegram.org")
        print(f"DNS api.telegram.org -> {ip} за {time.time() - t0:.1f}с",
              flush=True)
    except Exception as e:
        print(f"DNS не вышел за {time.time() - t0:.1f}с: {e}", flush=True)
    print("Бот запущен. Ctrl+C — остановить.")

    # Режим длинного опроса держит соединение 15 секунд — бесплатные
    # прокси часто не выдерживают. Если не вышло — переходим на короткие
    # запросы (мгновенные), они проходят через почти любой прокси.
    long_mode = True
    short_ok = 0

    while True:
        try:
            _status.update(stage="getUpdates", long=long_mode, offset=offset)
            if long_mode:
                updates = api("getUpdates", attempts=2, offset=offset,
                              timeout=POLL_SECONDS,
                              allowed_updates=["message"])
                short_ok = 0
            else:
                updates = api("getUpdates", attempts=1, offset=offset,
                              timeout=0, allowed_updates=["message"])
                short_ok += 1
                if short_ok >= 3:
                    long_mode = True
                    print("Прокси стабилен — возвращаюсь к длинному опросу")
                if not updates.get("result"):
                    time.sleep(2)
            _status["stage"] = "разбор ответа опроса"
        except Exception as e:
            print("getUpdates error:", e)
            _status["stage"] = "ошибка опроса, повтор"
            if long_mode:
                long_mode = False
                print("Перехожу на короткие запросы (прокси не держит длинные)")
            time.sleep(2)
            continue

        for upd in updates.get("result", []):
            offset = upd["update_id"] + 1
            msg = upd.get("message") or {}
            chat_id = (msg.get("chat") or {}).get("id")
            text = (msg.get("text") or "").strip()
            user_id = (msg.get("from") or {}).get("id")
            if not chat_id or not text:
                continue

            print(f"[{chat_id}] {text[:80]}")
            log_message(msg.get("from") or {}, text)

            # --- команды ---
            if text.startswith("/start"):
                send_text(chat_id,
                          "Привет! Я бот с бесплатным ИИ.\n"
                          "Просто напиши мне любое сообщение — я отвечу тем, "
                          "что напишет ИИ.\n\n"
                          "Команды:\n"
                          "/reset — очистить историю диалога\n"
                          "/model — показать текущую модель ИИ\n"
                          "/help — помощь")
                continue
            if text.startswith("/stats"):
                if user_id and str(user_id) == str(ADMIN_CHAT_ID):
                    send_text(chat_id, stats_report())
                else:
                    send_text(chat_id, "⛔ Команда доступна только владельцу бота.")
                continue
            if text.startswith("/help"):
                send_text(chat_id,
                          "Напиши любое сообщение — ИИ ответит.\n"
                          "/reset — начать диалог заново (забыть контекст)\n"
                          "ИИ отвечает раз в ~45 секунд, если ждёшь — "
                          "это бесплатный лимит.")
                continue
            if text.startswith("/reset"):
                history[chat_id] = []
                send_text(chat_id, "История очищена, начинаем заново.")
                continue
            if text.startswith("/model"):
                if POLL_KEY:
                    current = POLL_MODELS.replace(",", "\n• ")
                    send_text(chat_id, "Сейчас используются модели:\n• "
                              + current)
                else:
                    send_text(chat_id,
                              f"Сейчас используется модель: {MODEL} "
                              "(без ключа)")
                continue

            # --- запрос к ИИ ---
            history.setdefault(chat_id, []).append(
                {"role": "user", "content": text})

            send_status = api("sendMessage", chat_id=chat_id,
                              text="⏳ Отправляю ИИ...")
            status_id = send_status.get("result", {}).get("message_id")

            _status["stage"] = "ждём ответ ИИ"
            try:
                answer = call_ai(split_history(history[chat_id]))
            except Exception as e:
                history[chat_id].pop()  # не храним неотвеченное
                send_text(chat_id, f"❌ ИИ недоступен: {e}")
                continue

            history[chat_id].append(
                {"role": "assistant", "content": answer})
            if len(history[chat_id]) > MAX_HISTORY * 2:
                history[chat_id] = history[chat_id][-MAX_HISTORY * 2:]

            if status_id:  # убираем сообщение "ждите"
                try:
                    api("deleteMessage", chat_id=chat_id, message_id=status_id)
                except Exception:
                    pass

            send_text(chat_id, answer)
            _status["stage"] = "ответ отправлен"


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nБот остановлен.")
