import json
import os
import queue
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lock = threading.Lock()      # защищает данные ниже
log = []                     # сообщения в порядке получения
clock = 0                    # часы Лэмпорта
received = set()             # id уже принятых сообщений
sent = 0                     # сколько сообщений отправил этот узел
outbox = {peer: queue.Queue() for peer in PEERS}   # очередь на каждого соседа


def sender(peer):
    while True:
        message = outbox[peer].get()
        data = json.dumps(message).encode()
        while True:                  # повторяем, пока сосед не ответит
            try:
                request = urllib.request.Request(
                    f"http://{peer}/msg", data, {"Content-Type": "application/json"})
                with urllib.request.urlopen(request, timeout=1):
                    break
            except OSError:
                time.sleep(0.2)


vc = {}                      # векторные часы этого узла


def say(text):
    global clock, sent
    with lock:
        clock += 1
        sent += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        entry = {"text": text, "from": NODE_ID, "lamport": clock, "vc": dict(vc)}
        log.append(entry)
        for q in outbox.values():
            q.put({"id": f"{NODE_ID}-{sent}", "entry": entry})


def receive(message):
    global clock
    with lock:
        if message["id"] in received:      # дубликат
            return
        received.add(message["id"])
        entry = message["entry"]
        clock = max(clock, entry["lamport"]) + 1
        for node, count in entry["vc"].items():
            vc[node] = max(vc.get(node, 0), count)
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        log.append(entry)

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/msg":
            receive(self.body())
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()