import http.server
import os
import threading
import time
import urllib.error
import urllib.request

RENDER_URL = os.getenv("RENDER_URL", "https://media-downloader-bot-2ia1.onrender.com").rstrip("/")
PORT = int(os.getenv("PORT", "8080"))
WAKE_TIMEOUT = int(os.getenv("WAKE_TIMEOUT", "120"))


def wake_and_forward(body: bytes, secret: str, content_type: str):
    # 1. Ping Render health endpoint until awake
    deadline = time.time() + WAKE_TIMEOUT
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"{RENDER_URL}/", timeout=15) as r:
                if r.status == 200:
                    break
        except Exception:
            pass
        time.sleep(5)
    else:
        print(f"[wake] Timed out waiting for {RENDER_URL} after {WAKE_TIMEOUT}s")
        return

    # 2. Forward the original Telegram webhook update
    headers = {"Content-Type": content_type or "application/json"}
    if secret:
        headers["X-Telegram-Bot-Api-Secret-Token"] = secret
    req = urllib.request.Request(f"{RENDER_URL}/webhook", data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            print(f"[forward] {r.status} -> {RENDER_URL}/webhook")
    except urllib.error.HTTPError as e:
        print(f"[forward] HTTP {e.code}: {e.reason}")
    except Exception as e:
        print(f"[forward] Error: {e}")


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"Wake proxy running")

    def do_POST(self):
        if self.path != "/webhook":
            self.send_response(404)
            self.end_headers()
            return
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        secret = self.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
        content_type = self.headers.get("Content-Type", "application/json")

        # Reply 200 immediately so Telegram never times out or backs off
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"OK")

        threading.Thread(
            target=wake_and_forward, args=(body, secret, content_type), daemon=True
        ).start()

    def log_message(self, fmt, *args):
        print(f"[http] {fmt % args}")


if __name__ == "__main__":
    print(f"Wake proxy listening on :{PORT} -> {RENDER_URL}")
    http.server.ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
