"""Exercise a real local worker and export only demo artifacts and events."""
import json
import socket
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.request import urlopen

out = Path("web/public/replay")
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    address = "127.0.0.1:%d" % sock.getsockname()[1]


def request(path, post=False):
    with urlopen(f"http://{address}/api/{path}", data=b"" if post else None, timeout=5) as res:
        return res.read()


def wait_for(path, ready):
    for _ in range(200):
        if server.poll() is not None:
            raise RuntimeError("Demo API stopped")
        try:
            body = json.loads(request(path))
            if ready(body):
                return body
        except OSError:
            pass
        time.sleep(0.1)
    raise TimeoutError(path)


with tempfile.TemporaryDirectory() as tmp:
    server = subprocess.Popen(["bin/forktrace", "api", "--addr", address,
                               "--db", tmp + "/demo.db", "--scratch", tmp,
                               "--demo-input", "demo/sample.png"])
    try:
        wait_for("health", lambda body: body["ok"])
        job = json.loads(request("demo/start", True))
        path = "jobs/" + job["job_id"] + "/"
        crash = wait_for(path + "timeline", lambda t: t["live"]["outstanding_lease"]
                         and any(e["type"] == "worker_exited" for e in t["events"]))
        request("demo/restart", True)
        done = wait_for(path + "timeline", lambda t: t["job"]["status"] == "completed")
        if not any(s["name"] == "thumbnail" and s["adopted"] for s in done["steps"]):
            raise RuntimeError("Expected thumbnail adoption")
        for name, data in [("start", job), ("crash", crash), ("done", done)]:
            (out / (name + ".json")).write_text(json.dumps(data))
        for step in ["normalize", "thumbnail", "manifest"]:
            ext = ".json" if step == "manifest" else ".png"
            (out / (step + ext)).write_bytes(request(path + "artifacts/" + step))
    finally:
        server.terminate()
        server.wait()
