#!/usr/bin/env python3
"""Курсант-Квест — общий сервер дуэлей и рейтинга.

Даёт всем ноутбукам один общий список игроков (по ID) + рейтинг,
и живые дуэли в реальном времени через WebSocket.

Запуск локально:
    py duel_server.py            # слушает 127.0.0.1:8900
    py duel_server.py --host 0.0.0.0 --port 8900

На Render: порт берётся из переменной окружения PORT.
"""
import argparse
import asyncio
import json
import os
import time

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import uvicorn

STORE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "server_state.json")

app = FastAPI(title="Курсант-Квест — сервер дуэлей")

# Разрешаем подключения с любых ноутов/браузеров.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Хранилище игроков и дуэлей
# ---------------------------------------------------------------------------
class Store:
    def __init__(self):
        self.players = {}      # id -> profile dict
        self.duels = {}        # duel_id -> state
        self._seq = 0

    # ---- персистентность ----
    def save(self):
        try:
            with open(STORE_FILE, "w", encoding="utf-8") as f:
                json.dump({"players": list(self.players.values())}, f, ensure_ascii=False, indent=2)
        except Exception:
            pass

    def load(self):
        try:
            with open(STORE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            for p in data.get("players", []):
                pid = str(p.get("id"))
                if pid:
                    self.players[pid] = p
        except Exception:
            pass

    def upsert(self, p):
        pid = str(p["id"])
        old = self.players.get(pid)
        if old:
            for k, v in p.items():
                old[k] = v
            self.players[pid] = old
            return old
        self.players[pid] = p
        self.save()
        return p

    def get(self, pid):
        return self.players.get(str(pid))

    def all(self):
        return list(self.players.values())

    def new_duel_id(self):
        self._seq += 1
        return "d" + str(int(time.time() * 1000)) + "_" + str(self._seq)


store = Store()

ROUND_QUESTIONS = []  # сервер хранит вопросы дуэли (задаются из игры генератора)

# Параметры боя в стиле Clash Royale
TOWER_HP = 5000
TOWER_DAMAGE_CORRECT = 700      # урон по башне противника за верный ответ
TOWER_DAMAGE_FAST = 300         # доп. урон, если ответил быстрее соперника
TOWER_REWARD_CORRECT = 15       # очки за верный ответ (начисляются победителю боя)
ROUND_SECONDS = 20              # сколько секунд на ответ в каждом раунде
DUEL_ROUNDS = 5                 # раундов в бою


def public_player(p):
    return {
        "id": p.get("id"),
        "lastname": p.get("lastname", ""),
        "firstname": p.get("firstname", ""),
        "score": p.get("score", 0),
        "correct": p.get("correct", 0),
        "total": p.get("total", 0),
        "kepes": p.get("kepes", 0),
        "rank": p.get("rank", 0),
        "studiedCount": p.get("studiedCount", 0),
        "wins": p.get("wins", 0),
        "losses": p.get("losses", 0),
        "draws": p.get("draws", 0),
        "online": p.get("online", False),
    }


# Полный профиль со всем прогрессом игрока (для восстановления на любом ноуте).
def full_profile(p):
    prof = public_player(p)
    prof["studied"] = p.get("studied", [])
    prof["answered"] = p.get("answered", [])
    prof["hintCache"] = p.get("hintCache", {})
    prof["friends"] = p.get("friends", [])
    prof["hasScooter"] = bool(p.get("hasScooter", False))
    prof["restBonus"] = p.get("restBonus", "")
    return prof


# ---------------------------------------------------------------------------
# REST API
# ---------------------------------------------------------------------------
@app.on_event("startup")
async def _startup():
    store.load()


@app.get("/health")
async def health():
    return {"ok": True, "players": len(store.players)}


@app.get("/debug")
async def debug():
    return {
        "players": {k: public_player(v) for k, v in store.players.items()},
        "duels": store.duels,
        "connections": list(manager.connections.keys()),
    }


@app.get("/players")
async def players():
    return [public_player(p) for p in store.all()]


@app.post("/register")
async def register(payload: dict):
    pid = payload.get("id")
    if pid is None:
        return {"error": "no id"}
    pid = str(pid)
    now = int(time.time())
    old = store.get(pid)
    # полный прогресс передаём дальше (восстановление/сохранение)
    prof = {
        "id": int(pid) if str(pid).isdigit() else pid,
        "lastname": payload.get("lastname") or (old or {}).get("lastname") or "",
        "firstname": payload.get("firstname") or (old or {}).get("firstname") or "",
        "score": payload.get("score", (old or {}).get("score", 0)),
        "correct": payload.get("correct", (old or {}).get("correct", 0)),
        "total": payload.get("total", (old or {}).get("total", 0)),
        "kepes": payload.get("kepes", (old or {}).get("kepes", 0)),
        "rank": payload.get("rank", (old or {}).get("rank", 0)),
        "studiedCount": payload.get("studiedCount", (old or {}).get("studiedCount", 0)),
        "studied": payload.get("studied", (old or {}).get("studied", [])),
        "answered": payload.get("answered", (old or {}).get("answered", [])),
        "hintCache": payload.get("hintCache", (old or {}).get("hintCache", {})),
        "friends": payload.get("friends", (old or {}).get("friends", [])),
        "wins": payload.get("wins", (old or {}).get("wins", 0)),
        "losses": payload.get("losses", (old or {}).get("losses", 0)),
        "draws": payload.get("draws", (old or {}).get("draws", 0)),
        "hasScooter": bool(payload.get("hasScooter", (old or {}).get("hasScooter", False))),
        "restBonus": payload.get("restBonus", (old or {}).get("restBonus", "")),
        "lastSeen": now,
        "online": True,
    }
    saved = store.upsert(prof)
    store.save()
    await broadcast_players()
    return full_profile(saved)


@app.post("/login")
async def login(payload: dict):
    """Восстановить прогресс игрока по имени+фамилии или по ID."""
    name = payload.get("name")
    pid = payload.get("id")
    if pid is None and not name:
        return {"error": "no id or name"}
    cand = None
    if pid is not None:
        cand = store.get(str(pid))
    if cand is None and name:
        lname, _, fname = (name or "").strip().partition(" ")
        lk = lambda s: str(s or "").strip().lower()
        for p in store.all():
            if lk(p.get("lastname")) == lk(lname) and (not fname or lk(p.get("firstname")) == lk(fname)):
                cand = p
                break
    if not cand:
        return {"error": "not found"}
    cand["online"] = True
    cand["lastSeen"] = int(time.time())
    store.save()
    await broadcast_players()
    return full_profile(cand)


@app.post("/sync")
async def sync_progress(payload: dict):
    """Игра шлёт свой результат (прохождения), сервер хранит максимум и полный прогресс."""
    pid = payload.get("id")
    if pid is None:
        return {"error": "no id"}
    pid = str(pid)
    old = store.get(pid) or {}
    def _max(a, b):
        return a if a is None or b is None else max(a, b)
    prof = {
        "id": int(pid) if str(pid).isdigit() else pid,
        "lastname": payload.get("lastname", old.get("lastname", "")),
        "firstname": payload.get("firstname", old.get("firstname", "")),
        "score": max(payload.get("score", 0), old.get("score", 0)),
        "correct": max(payload.get("correct", 0), old.get("correct", 0)),
        "total": max(payload.get("total", 0), old.get("total", 0)),
        "kepes": max(payload.get("kepes", 0), old.get("kepes", 0)),
        "rank": max(payload.get("rank", 0), old.get("rank", 0)),
        "studiedCount": max(payload.get("studiedCount", 0), old.get("studiedCount", 0)),
        "studied": dedupe(old.get("studied", []) + (payload.get("studied") or [])),
        "answered": dedupe(old.get("answered", []) + (payload.get("answered") or [])),
        "hintCache": merge_dict(old.get("hintCache", {}), payload.get("hintCache") or {}),
        "friends": dedupe(old.get("friends", []) + (payload.get("friends") or [])),
        "wins": max(payload.get("wins", 0), old.get("wins", 0)),
        "losses": max(payload.get("losses", 0), old.get("losses", 0)),
        "draws": max(payload.get("draws", 0), old.get("draws", 0)),
        "hasScooter": bool((payload.get("hasScooter") or old.get("hasScooter") or False)),
        "restBonus": (payload.get("restBonus") or old.get("restBonus") or ""),
        "lastSeen": int(time.time()),
        "online": True,
    }
    saved = store.upsert(prof)
    store.save()
    await broadcast_players()
    return full_profile(saved)


def dedupe(lst):
    seen = set()
    out = []
    for x in lst or []:
        key = str(x)
        if key not in seen:
            seen.add(key)
            out.append(x)
    return out


def merge_dict(a, b):
    out = dict(a or {})
    for k, v in (b or {}).items():
        out[k] = v
    return out


@app.get("/rating")
async def rating():
    arr = sorted(store.all(), key=lambda p: (-(p.get("score") or 0), -(p.get("correct") or 0)))
    return [public_player(p) for p in arr]


# ---------------------------------------------------------------------------
# WebSocket — живые дуэли
# ---------------------------------------------------------------------------
class ConnectionManager:
    def __init__(self):
        self.connections = {}  # pid -> WebSocket

    async def connect(self, pid, ws):
        self.connections[str(pid)] = ws
        p = store.get(pid)
        if p:
            p["online"] = True
            store.save()

    def disconnect(self, pid):
        pid = str(pid)
        self.connections.pop(pid, None)
        p = store.get(pid)
        if p:
            p["online"] = False
            store.save()

    async def send(self, pid, data):
        ws = self.connections.get(str(pid))
        if ws:
            await ws.send_text(json.dumps(data, ensure_ascii=False))

    async def broadcast(self, data, exclude=None):
        for pid, ws in list(self.connections.items()):
            if pid == exclude:
                continue
            try:
                await ws.send_text(json.dumps(data, ensure_ascii=False))
            except Exception:
                pass


manager = ConnectionManager()


async def broadcast_players():
    lst = [public_player(p) for p in store.all()]
    await manager.broadcast({"type": "players", "players": lst})


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    pid = None
    try:
        msg = await ws.receive_text()
        first = json.loads(msg)
        pid = str(first.get("id"))
        if not pid or not store.get(pid):
            await ws.send_text(json.dumps({"type": "error", "message": "Игрок не найден на сервере. Сначала зарегистрируйся."}, ensure_ascii=False))
            await ws.close()
            return
        await manager.connect(pid, ws)
        await ws.send_text(json.dumps({"type": "hello", "pid": pid, "players": [public_player(p) for p in store.all()]}, ensure_ascii=False))
        await broadcast_players()
        # обрабатываем входящие команды
        while True:
            raw = await ws.receive_text()
            msg = json.loads(raw)
            await handle_message(ws, pid, msg)
    except WebSocketDisconnect:
        pass
    except Exception as e:
        import traceback
        print("WS ERROR:", repr(e))
        traceback.print_exc()
    finally:
        manager.disconnect(pid)
        await broadcast_players()


async def handle_message(ws, pid, msg):
    t = msg.get("type")

    if t == "ping":
        await manager.send(pid, {"type": "pong"})

    # Создать бой: ждём соперника
    elif t == "create_duel":
        opponent = str(msg.get("opponent"))
        questions = msg.get("questions", [])  # без правильных ответов
        answers = msg.get("answers", [])      # правильные ответы — на сервере (анти-чит)
        duel_id = store.new_duel_id()
        store.duels[duel_id] = {
            "id": duel_id,
            "creator": pid,
            "opponent": opponent,
            "questions": questions[:DUEL_ROUNDS],
            "answers": answers[:DUEL_ROUNDS],
            "state": "waiting",
            "round": -1,               # отвечает за то, какой вопрос сейчас показывать
            "round_started_at": None,
            "ready": {},               # кто готов начать раунд
            "answers_round": {},       # pid -> {"idx":..., "t":...}
            "hp": {pid: TOWER_HP, opponent: TOWER_HP},
            "correct": {pid: 0, opponent: 0},
            "scores": {pid: 0, opponent: 0},
            "created_at": int(time.time()),
        }
        await manager.send(pid, {"type": "duel_created", "duel": duel_id})
        await manager.send(opponent, {"type": "duel_invite", "duel": duel_id, "from": pid,
                                      "challenger": public_player(store.get(pid))})

    # Принять бой
    elif t == "accept_duel":
        duel = store.duels.get(msg.get("duel"))
        if not duel or duel["opponent"] != pid:
            await manager.send(pid, {"type": "error", "message": "Бой недоступен."})
            return
        duel["state"] = "ready"
        await _broadcast_arena(duel)
        # стартуем первый раунд
        await _start_round(duel)

    # Отказаться от боя
    elif t == "decline_duel":
        duel = store.duels.get(msg.get("duel"))
        if duel:
            await manager.send(duel["creator"], {"type": "duel_declined", "duel": duel["id"]})
            store.duels.pop(duel["id"], None)

    # Игрок ответил на текущий вопрос
    elif t == "answer":
        duel = store.duels.get(msg.get("duel"))
        if not duel or duel["state"] != "battle":
            return
        if pid in duel["answers_round"]:
            return  # уже ответил
        now = time.time()
        duel["answers_round"][pid] = {"idx": msg.get("idx"), "t": round(now - (duel["round_started_at"] or now), 2)}
        # как только оба ответили — разбираем раунд
        if len(duel["answers_round"]) >= 2:
            await _resolve_round(duel)
        else:
            # первому уже показали подтверждение быстро (для UX)
            await _broadcast_arena(duel)

    # Оба готовы к следующему раунду / пропуск таймера — инициируется сервером по таймеру.
    elif t == "next":
        duel = store.duels.get(msg.get("duel"))
        if duel and duel["state"] == "battle":
            await _next_round(duel)

    # Отмена созданного боя (пока ждём соперника)
    elif t == "cancel_duel":
        duel = store.duels.get(msg.get("duel"))
        if duel and duel["creator"] == pid and duel["state"] == "waiting":
            store.duels.pop(duel["id"], None)
            await manager.send(duel["opponent"], {"type": "duel_cancelled", "duel": duel["id"]})


def _round_seconds(duel):
    return ROUND_SECONDS


async def _start_round(duel):
    duel["state"] = "battle"
    duel["resolving"] = False
    duel["round"] += 1
    duel["answers_round"] = {}
    duel["round_started_at"] = time.time()
    # таймер на раунд
    asyncio.create_task(_round_timer(duel))
    await _broadcast_arena(duel)


async def _round_timer(duel):
    await asyncio.sleep(ROUND_SECONDS)
    # если раунд ещё идёт и оба не ответили — тикаем: кто не ответил, тот без урона, продолжаем
    if duel["state"] == "battle" and len(duel["answers_round"]) < 2:
        # имитируем «не ответил» — помечаем оставшихся как неответивших (idx=-1)
        for side in (duel["creator"], duel["opponent"]):
            if side not in duel["answers_round"]:
                duel["answers_round"][side] = {"idx": -1, "t": ROUND_SECONDS}
        await _resolve_round(duel)


async def _resolve_round(duel):
    if duel["state"] != "battle" or duel.get("resolving"):
        return
    duel["resolving"] = True
    cid, oid = duel["creator"], duel["opponent"]
    a = duel["answers_round"].get(cid, {"idx": -1, "t": 999})
    b = duel["answers_round"].get(oid, {"idx": -1, "t": 999})
    r = duel["round"]
    qa, qb = duel["answers"][r] if r < len(duel["answers"]) else None, None

    # Определяем, кто верно ответил
    a_correct = qa is not None and a["idx"] == qa["correct"]
    b_correct = qa is not None and b["idx"] == qa["correct"]

    events = []
    # Урон от верного ответа
    if a_correct:
        duel["hp"][oid] = max(0, duel["hp"][oid] - TOWER_DAMAGE_CORRECT)
        events.append({"side": "left", "dmg": TOWER_DAMAGE_CORRECT, "reason": "correct"})
    if b_correct:
        duel["hp"][cid] = max(0, duel["hp"][cid] - TOWER_DAMAGE_CORRECT)
        events.append({"side": "right", "dmg": TOWER_DAMAGE_CORRECT, "reason": "correct"})

    # Бонус за скорость: если оба верно ответили, быстрее нанёс чуть больше
    if a_correct and b_correct:
        if a["t"] < b["t"]:
            duel["hp"][oid] = max(0, duel["hp"][oid] - TOWER_DAMAGE_FAST)
            events.append({"side": "left", "dmg": TOWER_DAMAGE_FAST, "reason": "fast"})
        elif b["t"] < a["t"]:
            duel["hp"][cid] = max(0, duel["hp"][cid] - TOWER_DAMAGE_FAST)
            events.append({"side": "right", "dmg": TOWER_DAMAGE_FAST, "reason": "fast"})

    if a_correct:
        duel["correct"][cid] += 1
        duel["scores"][cid] += TOWER_REWARD_CORRECT
    if b_correct:
        duel["correct"][oid] += 1
        duel["scores"][oid] += TOWER_REWARD_CORRECT

    # Показываем, кто ответил (без ответов соперника)
    for side, other in ((cid, oid), (oid, cid)):
        await manager.send(side, {"type": "round_result", "duel": duel["id"], "round": r,
                                  "my_ok": (duel["answers_round"][side]["idx"] == qa["correct"] if qa else False),
                                  "their_ok": (duel["answers_round"][other]["idx"] == qa["correct"] if qa else False),
                                  "my_t": duel["answers_round"][side]["t"],
                                  "their_t": duel["answers_round"][other]["t"],
                                  "events": events})

    # Проверяем победу (башня упала или кончились вопросы)
    won = None
    if duel["hp"][oid] <= 0 or duel["hp"][cid] <= 0:
        won = cid if duel["hp"][oid] <= 0 else oid
    if won is None and duel["round"] + 1 >= DUEL_ROUNDS:
        # ничья или по очкам
        if duel["hp"][cid] != duel["hp"][oid]:
            won = cid if duel["hp"][cid] > duel["hp"][oid] else oid
        else:
            won = "tie"
    if won is not None:
        duel["state"] = "finished"
        await _finish_duel(duel, won)
        return

    # иначе — следующий раунд
    await asyncio.sleep(1.2)
    if duel["state"] == "battle":
        await _start_round(duel)


async def _next_round(duel):
    if duel["state"] != "battle":
        return
    await _start_round(duel)


async def _broadcast_arena(duel):
    cid, oid = duel["creator"], duel["opponent"]
    for side in (cid, oid):
        other = oid if side == cid else cid
        await manager.send(side, {
            "type": "arena",
            "duel": duel["id"],
            "round": duel["round"],
            "totalRounds": DUEL_ROUNDS,
            "roundSeconds": ROUND_SECONDS,
            "state": duel["state"],
            "hp": {cid: duel["hp"][cid], oid: duel["hp"][oid]},
            "correct": {cid: duel["correct"][cid], oid: duel["correct"][oid]},
            "scores": {cid: duel["scores"][cid], oid: duel["scores"][oid]},
            "question": duel["questions"][duel["round"]] if duel["state"] == "battle" and 0 <= duel["round"] < len(duel["questions"]) else None,
            "options": (duel["questions"][duel["round"]].get("options") if duel["state"] == "battle" and 0 <= duel["round"] < len(duel["questions"]) else None),
            "my": side,
            "you": other,
            "myAnswer": duel["answers_round"].get(side),
            "yourAnswer": duel["answers_round"].get(other),
            "youName": public_player(store.get(other)).get("lastname", "Соперник") + " " + (public_player(store.get(other)).get("firstname", "") or "")[:1] + ".",
        })


async def _finish_duel(duel, won):
    cid, oid = duel["creator"], duel["opponent"]

    # --- статистика побед/поражений ---
    def bump(id_key, win):
        p = store.get(id_key)
        if p:
            p["wins"] = p.get("wins", 0) + (1 if win is True else 0)
            p["losses"] = p.get("losses", 0) + (1 if win is False else 0)
            p["draws"] = p.get("draws", 0) + (1 if win is None else 0)
    if won == "tie":
        bump(cid, None); bump(oid, None)
    else:
        bump(cid, won == cid); bump(oid, won == oid)
    store.save()

    for side in (cid, oid):
        other = oid if side == cid else cid
        if won == "tie":
            winner = "tie"
        else:
            winner = "me" if won == side else "you"
        await manager.send(side, {
            "type": "duel_final",
            "duel": duel["id"],
            "winner": winner,
            "my": side,
            "you": other,
            "youName": (public_player(store.get(other)).get("lastname", "") + " " + (public_player(store.get(other)).get("firstname", "") or "")[:1] + ".").strip(),
            "hp": {cid: duel["hp"][cid], oid: duel["hp"][oid]},
            "correct": {cid: duel["correct"][cid], oid: duel["correct"][oid]},
            "scores": {cid: duel["scores"][cid], oid: duel["scores"][oid]},
            "stats": {"wins": store.get(side).get("wins",0) if store.get(side) else 0,
                      "losses": store.get(side).get("losses",0) if store.get(side) else 0,
                      "draws": store.get(side).get("draws",0) if store.get(side) else 0},
        })
    store.duels.pop(duel["id"], None)


# ---------------------------------------------------------------------------
# Входная точка
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8900")))
    args = parser.parse_args()
    print(f"Сервер дуэлей запущен на http://{args.host}:{args.port}")
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":
    main()
