"""Differential CLI test with a one-tick reference scheduler. Python 3.9+."""
import json
import math
import random
import subprocess
import sys
from collections import Counter

exe = sys.argv[1] if len(sys.argv) > 1 else "target/release/queueforge"
header = "id,tenant,arrival,service\n"


def invoke(data, *args):
    return subprocess.run([exe, "-", "--json", *args], input=header + data,
                          capture_output=True, text=True, check=False)


def reference(rows, quantum):
    # Scan the ready list each tick. Only the tenant order survives dispatch.
    rows = sorted(rows, key=lambda x: x[2])
    left = {i: size for i, _, _, size in rows}
    start, finish, wait, log, order = {}, {}, Counter(), [], []
    running = None
    while len(finish) < len(rows):
        t = len(log)
        ready = [(i, k) for i, k, a, _ in rows if a <= t and left[i]]
        for _, k in ready:
            if k not in order:
                order.append(k)
        if running and (not left[running] or (quantum and credit == 0)):
            order.remove(owner)
            if any(k == owner for _, k in ready):
                order.append(owner)
            running = None
        if not ready:
            log.append(None)
            continue
        if not running:
            running, owner = (next(pair for pair in ready if pair[1] == order[0])
                              if quantum else ready[0])
            credit = quantum
            start.setdefault(running, t)
        for i, _ in ready:
            if i != running:
                wait[i] += 1
        left[running] -= 1
        credit -= 1
        log.append(owner)
        if not left[running]:
            finish[running] = t + 1
    return log, start, finish, wait


def verify(rows, q, window):
    data = "".join(f"{i},{k},{a},{d}\n" for i, k, a, d in rows)
    p = invoke(data, "--quantum", str(q), "--window", str(window))
    assert p.returncode == 0, (data, p.stderr)
    reports = json.loads(p.stdout)["reports"]
    assert [r["policy"] for r in reports] == ["fifo", "fair"]
    for r, quantum in zip(reports, (0, q)):
        log, start, finish, wait = reference(rows, quantum)
        total = sum(row[3] for row in rows)
        assert r["busy"] == total and r["end"] == len(log)
        assert math.isclose(r["utilization"], total / len(log))
        shares = {k: log[:window].count(k) for _, k, a, _ in rows if a < window}
        assert shares == r["service_by_tenant"]
        jain = sum(shares.values())**2 / (len(shares)*sum(x*x for x in shares.values()))
        assert math.isclose(r["jain"], jain)
        expected = [dict(id=i, tenant=k, arrival=a, service=d, start=start[i],
                         finish=finish[i], wait=wait[i], response=start[i]-a)
                    for i, k, a, d in sorted(rows, key=lambda x: x[2])]
        assert expected == r["jobs"], (data, q, expected, r)
        assert r["max_response"] == max(j["response"] for j in expected)
        times = sorted(j["wait"] for j in expected)
        for n in (50, 95, 99):
            assert r["wait"][f"p{n}"] == times[math.ceil(n*len(rows)/100)-1]


rng = random.Random(424242)
for _ in range(250):
    rows = [(str(i), rng.choice("ABCDE"), rng.randrange(35), rng.randint(1, 9))
            for i in range(rng.randint(1, 25))]
    end = 0
    for _, _, a, d in sorted(rows, key=lambda x: x[2]):
        end = max(end, a) + d
    verify(rows, rng.randint(1, 12), rng.randint(min(x[2] for x in rows)+1, end))
for data in ("", "x,a,0,0", "x,a,0,1\nx,b,2,1", "x,b,-1,2", "bad!,a,0,1",
             "x,a,18446744073709551615,1", "x,a,0,10000001", "x,a,0"):
    p = invoke(data)
    assert p.returncode == 2 and not p.stdout and p.stderr, data
print("250 differential cases and 8 rejected traces passed")
