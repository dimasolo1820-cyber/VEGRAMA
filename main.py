from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import asyncio
import json
import time
import uvicorn

app = FastAPI()
clients = []  # список (client_id, websocket)


async def heartbeat(ws: WebSocket):
    """Каждые 15 секунд шлём ping, чтобы Render не рвал соединение по простою."""
    try:
        while True:
            await asyncio.sleep(15)
            await ws.send_text(json.dumps({"type": "ping"}))
    except Exception:
        pass


@app.websocket("/ws/{client_id}")
async def ws_endpoint(websocket: WebSocket, client_id: str):
    await websocket.accept()
    clients.append((client_id, websocket))
    print(f"[+] Подключился {client_id}, всего: {len(clients)}")

    hb_task = asyncio.create_task(heartbeat(websocket))

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                data = json.loads(raw)
            except Exception:
                data = {"chatId": "general", "text": raw, "fromName": client_id}

            # Игнорируем pong от клиента
            if data.get("type") == "pong":
                continue

            data["fromId"] = client_id
            data["time"] = time.strftime("%H:%M")
            data["id"] = f"{time.time()}-{client_id}"
            payload = json.dumps(data, ensure_ascii=False)

            for cid, c in list(clients):
                try:
                    await c.send_text(payload)
                except Exception:
                    clients[:] = [(i, s) for i, s in clients if s is not c]

    except WebSocketDisconnect:
        clients[:] = [(i, s) for i, s in clients if s is not websocket]
        print(f"[-] Отключился {client_id}, осталось: {len(clients)}")
    finally:
        hb_task.cancel()


@app.get("/")
async def root():
    return HTMLResponse("Vegram server is up")


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
