"""Damage the WAL of a released Loki image after SIGKILL and compare the counter with the entries left."""
import concurrent.futures, json, pathlib, re, subprocess, sys, tempfile, time, urllib.parse, urllib.request

IMAGE, BINARY, HERE = sys.argv[1], (sys.argv[2:] or [None])[0], pathlib.Path(__file__).resolve().parent
SELECTOR, PUSHES = '{job="wal-test"}', 20


def sh(*args):
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout.strip()


def get(url):
    with urllib.request.urlopen(url, timeout=10) as r:
        return r.read().decode()


class Loki:
    def __init__(self, name, data):
        self.name, self.data = name, data

    def start(self, checkpoint="1h"):
        config = self.data.with_name(f"{self.name}-{checkpoint}.yaml")
        text = (HERE / "loki.yaml").read_text()
        assert text.count("checkpoint_duration: 1h") == 1
        config.write_text(text.replace("checkpoint_duration: 1h", f"checkpoint_duration: {checkpoint}"))
        config.chmod(0o644)
        sh("docker", "run", "-d", "--name", self.name, "--user", "0", "-p", "127.0.0.1::3100",
           "-v", f"{self.data}:/loki", "-v", f"{config}:/etc/loki/test.yaml:ro",
           *(["-v", f"{BINARY}:/usr/bin/loki:ro"] if BINARY else []),
           IMAGE, "-config.file=/etc/loki/test.yaml")
        self.url = "http://" + sh("docker", "port", self.name, "3100").splitlines()[0]
        for _ in range(120):
            try:
                if "ready" in get(self.url + "/ready"):
                    return
            except OSError:
                pass
            time.sleep(1)
        raise SystemExit(f"{self.name} not ready\n" + self.logs())

    def logs(self):
        r = subprocess.run(["docker", "logs", self.name], capture_output=True, text=True)
        return r.stdout + r.stderr

    def kill(self):
        sh("docker", "kill", "-s", "KILL", self.name)
        sh("docker", "wait", self.name)
        sh("docker", "rm", self.name)
        sh("sudo", "chmod", "-R", "a+rwX", str(self.data))

    def push(self, k, t0):
        body = {"streams": [{"stream": {"job": "wal-test"}, "values": [[str(t0 + k * 10**9), f"line {k}"]]}]}
        req = urllib.request.Request(self.url + "/loki/api/v1/push", json.dumps(body).encode(),
                                     {"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=10).read()

    def count(self, t0):
        q = urllib.parse.urlencode({"query": SELECTOR, "limit": 1000, "start": t0 - 10**9, "end": t0 + 600 * 10**9})
        res = json.loads(get(f"{self.url}/loki/api/v1/query_range?{q}"))
        return sum(len(s["values"]) for s in res["data"]["result"])

    def corruptions(self):
        found = re.findall(r'^loki_ingester_wal_corruptions_total\{type="(\w+)"\} (\S+)', get(self.url + "/metrics"), re.M)
        return {k: float(v) for k, v in found}


def flip(seg, ends):
    data = bytearray(seg.read_bytes())
    data[(ends[9] + ends[10]) // 2] ^= 0xFF
    seg.write_bytes(data)


def cut(seg, ends):
    with seg.open("r+b") as f:
        f.truncate((ends[18] + ends[19]) // 2)


def checkpoints(data):
    return re.findall(r"^checkpoint\.\d+$", sh("sudo", "ls", str(data / "wal")), re.M)


def flip_checkpoint(seg, ends):
    (path,) = seg.parent.glob("checkpoint.*/00000000")
    data = bytearray(path.read_bytes())
    data[20] ^= 0xFF
    path.write_bytes(data)


# name: (runs that write, damage, writes again on the damaged files, entries left, corruption counter)
CASES = {
    "intact": (1, lambda seg, ends: None, False, 20, {}),
    "two-intact": (2, lambda seg, ends: None, False, 40, {}),
    "flipped-byte": (1, flip, False, 10, {}),
    "flipped-byte-first-of-two": (2, flip, False, 10, {}),
    "cut-last-record": (1, cut, False, 19, {}),
    "cut-last-record-then-write": (1, cut, True, 19, {}),
    "first-segment-deleted": (2, lambda seg, ends: seg.unlink(), False, 0, {"segment": 1.0}),
    "checkpoint-intact": (1, lambda seg, ends: None, False, 20, {}),
    "checkpoint-flipped-byte": (1, flip_checkpoint, False, 0, {}),
}


if BINARY:  # built with the reader's error checked: every damaged file is counted
    CASES = {k: v[:4] + ({} if "intact" in k else {k.split("-")[0] if k.startswith("checkpoint") else "segment": 1.0},) for k, v in CASES.items()}


def run(name):
    runs, damage, again, left, counter = CASES[name]
    data = pathlib.Path(tempfile.mkdtemp(prefix="loki-"))
    data.chmod(0o777)
    loki, ends = Loki("wal-" + data.name, data), []
    t0 = (int(time.time()) - 300) * 10**9
    seg = data / "wal" / "00000000"
    for r in range(runs):
        loki.start("60s" if name.startswith("checkpoint") else "1h")
        for n in range(PUSHES):
            loki.push(r * PUSHES + n, t0)
            if r == 0:
                ends.append(int(sh("sudo", "stat", "-c", "%s", str(seg))))
        assert loki.count(t0) == (r + 1) * PUSHES
        if name.startswith("checkpoint"):
            assert not checkpoints(data), "checkpoint finished before the last push"
            for _ in range(150):
                if checkpoints(data):
                    break
                time.sleep(1)
            assert checkpoints(data)
        loki.kill()
    assert all(a < b for a, b in zip(ends, ends[1:])), ends
    damage(seg, ends)
    written = runs * PUSHES
    if again:
        loki.start()
        for n in range(PUSHES):
            loki.push(written + n, t0)
        written += PUSHES
        assert loki.count(t0) == left + PUSHES
        loki.kill()
    loki.start()
    result = dict(case=name, written=written, recovered=loki.count(t0), corruptions=loki.corruptions())
    result["log"] = [m for m in loki.logs().splitlines() if "recovery finished" in m or "with errors" in m]
    loki.kill()
    result["as_expected"] = (result["recovered"], result["corruptions"]) == (left, counter)
    return result


with concurrent.futures.ThreadPoolExecutor(4) as pool:
    results = list(pool.map(run, list(CASES) * 3))
for res in results:
    print(json.dumps(res), flush=True)
sys.exit(not all(r["as_expected"] for r in results))
