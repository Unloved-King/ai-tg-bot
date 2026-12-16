# -*- coding: utf-8 -*-
"""Диагностика: проверяет Telegram и ИИ с сервера GitHub."""
import json
import os
import socket
import time
import urllib.error
import urllib.request

TOKEN = os.environ.get("TG_TOKEN", "")
API = f"https://api.telegram.org/bot{TOKEN}"
AI_URL = "https://text.pollinations.ai/openai"


def post(url, payload, timeout=30):
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read().decode("utf-8", "ignore")


print("TG_TOKEN задан:", bool(TOKEN), "| длина:", len(TOKEN))
print("GITHUB_REPOSITORY:", os.environ.get("GITHUB_REPOSITORY"))

# 1) DNS и порт Telegram
try:
    ip = socket.gethostbyname("api.telegram.org")
    s = socket.create_connection((ip, 443), timeout=8)
    s.close()
    print("1) Telegram TCP:", "OK", ip)
except Exception as e:
    print("1) Telegram TCP: FAIL", e)

# 2) getMe напрямую
try:
    st, body = post(f"{API}/getMe", {})
    print("2) getMe:", st, body[:200])
except Exception as e:
    print("2) getMe: FAIL", type(e).__name__, str(e)[:200])

# 3) проба опроса: 8 коротких getUpdates с паузами.
# 409 = бот держит long-polling (значит опрашивает),
# 200 с пустым result = бот в этот момент НЕ опрашивает.
codes = []
for i in range(8):
    try:
        st, body = post(f"{API}/getUpdates", {"timeout": 0, "limit": 1})
        codes.append("200")
    except urllib.error.HTTPError as e:
        codes.append(str(e.code))
    except Exception as e:
        codes.append("ERR")
    time.sleep(3)
n409 = codes.count("409")
print("3) пробы getUpdates:", " ".join(codes),
      f"| доля 409: {n409}/{len(codes)}")
if n409 == len(codes):
    print("3) ВЫВОД: бот опрашивает Telegram постоянно")
elif n409 == 0:
    print("3) ВЫВОД: бот НЕ опрашивает (ни одной занятой линии)")
else:
    print("3) ВЫВОД: бот опрашивает с большими паузами")

# 4) бесплатный ИИ
try:
    st, body = post(AI_URL, {
        "model": "openai",
        "messages": [{"role": "user", "content": "Скажи одно слово: ок"}],
        "max_tokens": 500,
    }, timeout=60)
    print("4) ИИ:", st, body[:400])
except urllib.error.HTTPError as e:
    print("4) ИИ: HTTP", e.code, e.read().decode("utf-8", "ignore")[:400])
except Exception as e:
    print("4) ИИ: FAIL", type(e).__name__, str(e)[:300])

# 5) ЗАМЕР: сколько на самом деле занимает запрос к ИИ с ключом
# (те же модели и лимиты, что у бота) — это и есть время ответа пользователю
KEY = os.environ.get("POLLINATIONS_API_KEY", "")
MODELS = ("community/YoannDev90/vercel-nemotron-3.5-lightning:free,"
          "community/scriptsnsenses-sys/minimax-m3.1-flash-free,"
          "community/Saauf/mistral-large-4")
PROMPT = ("Ответь на русском в 3 предложениях: почему небо голубое? "
          "Это типичный запрос пользователя к боту.")
if KEY:
    for attempt in (1, 2):
        t0 = time.time()
        try:
            req = urllib.request.Request(
                "https://gen.pollinations.ai/v1/chat/completions",
                data=json.dumps({
                    "model": MODELS,
                    "messages": [{"role": "user", "content": PROMPT}],
                    "max_tokens": 1500,
                }).encode(),
                headers={"Content-Type": "application/json",
                         "Authorization": f"Bearer {KEY}"})
            with urllib.request.urlopen(req, timeout=120) as r:
                d = json.loads(r.read().decode("utf-8"))
            ans = d["choices"][0]["message"].get("content", "")
            print(f"5) ИИ с ключом (попытка {attempt}): "
                  f"{time.time() - t0:.1f} сек | {ans[:150]}")
            break
        except urllib.error.HTTPError as e:
            print(f"5) ИИ с ключом (попытка {attempt}): "
                  f"{time.time() - t0:.1f} сек | HTTP {e.code} "
                  f"{e.read().decode('utf-8', 'ignore')[:200]}")
        except Exception as e:
            print(f"5) ИИ с ключом (попытка {attempt}): "
                  f"{time.time() - t0:.1f} сек | {type(e).__name__} {e}")
else:
    print("5) POLLINATIONS_API_KEY не задан")

# 6) ЗАМЕР запасного пути (без ключа): покажет цену переключения
t0 = time.time()
try:
    st, body = post(AI_URL, {
        "model": "openai",
        "messages": [{"role": "user", "content": PROMPT}],
        "max_tokens": 1500,
    }, timeout=120)
    print(f"6) ИИ без ключа: {time.time() - t0:.1f} сек | "
          f"{body[:200]}".replace("\n", " "))
except urllib.error.HTTPError as e:
    print(f"6) ИИ без ключа: {time.time() - t0:.1f} сек | HTTP {e.code} "
          f"{e.read().decode('utf-8', 'ignore')[:200]}")
except Exception as e:
    print(f"6) ИИ без ключа: {time.time() - t0:.1f} сек | {type(e).__name__} {e}")

print("ДИАГНОСТИКА ЗАВЕРШЕНА")
