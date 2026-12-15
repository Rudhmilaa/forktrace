"""Run two independent public jobs, recovering the older one first."""
import json
import sys
import time
from urllib.request import Request, urlopen

base = sys.argv[1].rstrip("/")


def call(path, data=None):
    req = Request(base + "/api/" + path, headers={"Content-Type": "application/json"},
                  data=json.dumps(data).encode() if data is not None else None)
    with urlopen(req, timeout=40) as response:
        return json.load(response)


def wait(job, event):
    for _ in range(40):
        timeline = call(f"jobs/{job}/timeline")
        if any(e["type"] == event for e in timeline["events"]):
            return timeline
        time.sleep(0.4)
    raise TimeoutError(event)


with urlopen(base + "/") as page:
    assert b'id="root"' in page.read()
a, b = (call("demo/start", {})["job_id"] for _ in range(2))
assert a != b
for job in (a, b):
    crash = wait(job, "worker_exited")
    assert crash["live"]["outstanding_lease"]["artifact_present"]
    assert call(f"jobs/{job}/restart", {})["job_id"] == job
    done = wait(job, "job_completed")
    assert any(step["adopted"] and step["verified"] for step in done["steps"])
    seq = next(e["seq"] for e in done["events"] if e.get("step") == "thumbnail")
    for seed, attempts in [(42, 3), (7, 2)]:
        fork = call(f"jobs/{job}/forks", {"after_seq": seq, "seed": seed})
        assert fork["fixed"]["attempts"] == attempts
    if job == a:
        assert call(f"jobs/{b}/timeline")["job"]["status"] == "running"
print("Two worker crashes, independent recoveries and retry comparisons passed")
