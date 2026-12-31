"""Damage the WAL of a released Loki image after SIGKILL and compare the counter with the entries left."""
import concurrent.futures, json, pathlib, re, subprocess, sys, tempfile, time, urllib.parse, urllib.request

IMAGE, HERE = sys.argv[1], pathlib.Path(__file__).resolve().parent
SELECTOR, PUSHES = '{job="wal-test"}', 20


def sh(*args):
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout.strip()


def get(url):
    with urllib.request.urlopen(url, timeout=10) as r:
        return r.read().decode()


class Loki:
    def __init__(self, name, data):
        self.name, self.data = name, data

    def start(self):
        sh("docker", "run", "-d", "--name", self.name, "--user", "0", "-p", "127.0.0.1::3100",
           "-v", f"{self.data}:/loki", "-v", f"{HERE}/loki.yaml:/etc/loki/test.yaml:ro",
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


# name: (runs that write, damage)
CASES = {
    "intact": (1, lambda seg, ends: None),
    "flipped-byte": (1, flip),
    "flipped-byte-first-of-two": (2, flip),
    "cut-last-record": (1, cut),
    "first-segment-deleted": (2, lambda seg, ends: seg.unlink()),
}


def run(name):
    runs, damage = CASES[name]
    data = pathlib.Path(tempfile.mkdtemp(prefix="loki-"))
    data.chmod(0o777)
    loki, ends = Loki("wal-" + name, data), []
    t0 = (int(time.time()) - 300) * 10**9
    seg = data / "wal" / "00000000"
    for r in range(runs):
        loki.start()
        for n in range(PUSHES):
            loki.push(r * PUSHES + n, t0)
            if r == 0:
                ends.append(int(sh("sudo", "stat", "-c", "%s", str(seg))))
        assert loki.count(t0) == (r + 1) * PUSHES
        loki.kill()
    assert all(a < b for a, b in zip(ends, ends[1:])), ends
    damage(seg, ends)
    loki.start()
    result = dict(case=name, written=runs * PUSHES, recovered=loki.count(t0), corruptions=loki.corruptions())
    result["log"] = [m for m in loki.logs().splitlines() if "WAL segment recovery finished" in m or "with errors" in m]
    loki.kill()
    return result


with concurrent.futures.ThreadPoolExecutor(3) as pool:
    for res in pool.map(run, CASES):
        print(json.dumps(res, indent=1), flush=True)
