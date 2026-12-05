#!/usr/bin/env python3
"""
Автоматический прогон сценариев шага 5 (Lab 7) на реальных процессах, с kill -9.

    python test_scenarios.py            # все сценарии по порядку (они накапливают состояние кластера)
    python test_scenarios.py 1 2 3      # префикс цепочки

Сценарии:
  1. Bootstrap: 3 узла, PUT/GET, members={1,2,3}, majority=2
  2. Add: node4 (--joining) догоняет, admin add 4 -> members={1,2,3,4}, majority=3; PUT проходит;
     kill -9 одного старого узла - кластер жив (3 из 4)
  3. Remove: admin remove 4 -> members из 3; процесс node4 завершился; данные на месте
  4. Remove лидера: новый лидер из оставшихся, клиенты работают после failover
  5. Рестарт после add: возвращаем двух удалённых (-> 4 члена), kill -9 всех, запуск с ЗАВЕДОМО НЕВЕРНЫМ
     --initial-members: members должны восстановиться из лога/snapshot'а, а не из CLI
  6. Защита: remove, после которого не хватает живых на кворум, отклоняется (unsafe_remove)

Данные и логи: ../temp/test_run/ (чистится только эта подпапка).
"""
import os
import shutil
import subprocess
import sys
import time

import client as cl

HERE = os.path.dirname(os.path.abspath(__file__))
RUN = os.path.normpath(os.path.join(HERE, "..", "temp", "test_run"))
CLUSTER = cl.parse_cluster("1:9001,2:9002,3:9003,4:9004")
ENV = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONUTF8="1")
THRESHOLD = 20

expected = {}
rid = {"n": 0}
state = {"removed_leader": None}


class Cluster:
    def __init__(self):
        shutil.rmtree(RUN, ignore_errors=True)
        os.makedirs(os.path.join(RUN, "logs"))
        self.procs = {}

    def start(self, i, *extra):
        log = open(os.path.join(RUN, "logs", f"node{i}.log"), "ab")
        self.procs[i] = subprocess.Popen(
            [sys.executable, "-u", os.path.join(HERE, "node.py"), str(i),
             "--data-dir", os.path.join(RUN, "data"), "--snapshot-threshold", str(THRESHOLD),
             "--metrics-interval", "2", *extra],
            stdout=log, stderr=subprocess.STDOUT, cwd=HERE, env=ENV)
        wait_for(lambda: dump(i), timeout=15, what=f"старт узла {i}")

    def kill9(self, i):
        p = self.procs.pop(i, None)
        if p and p.poll() is None:
            p.kill()
            p.wait()
        print(f"    kill -9 узел {i}")

    def kill_all(self):
        for i in list(self.procs):
            self.kill9(i)

    def alive(self):
        return sorted(i for i, p in self.procs.items() if p.poll() is None)


def dump(i, full=False):
    return cl.send(CLUSTER[i], {"type": "DUMP", "full": full}, timeout=1.0)


def members_of(i):
    d = dump(i)
    return {int(k): v for k, v in d["members"].items()} if d else None


def leader():
    best = None
    for i in CLUSTER:
        r = dump(i)
        if r and r["state"] == "leader" and r["is_member"] and (best is None or r["term"] > best[1]):
            best = (i, r["term"])
    return best[0] if best else None


def wait_for(cond, timeout=30, what=""):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = cond()
        if v:
            return v
        time.sleep(0.25)
    raise AssertionError(f"таймаут ожидания: {what}")


def wait_leader(among=None):
    return wait_for(lambda: (lambda l: l if l and (among is None or l in among) else None)(leader()),
                    what="лидер")


def put(key, value):
    rid["n"] += 1
    msg = {"type": "PUT", "key": key, "value": value, "client_id": "w", "req_id": rid["n"]}
    r = cl.request(CLUSTER, msg, retries=25, verbose=False)
    if r.get("type") == "PUT_OK":
        expected[key] = value
    return r


def get(key):
    return cl.request(CLUSTER, {"type": "GET", "key": key}, retries=25, verbose=False)


def fill(n, prefix):
    for _ in range(n):
        k = f"{prefix}{rid['n'] + 1}"
        r = put(k, rid["n"] + 1)
        assert r["type"] == "PUT_OK", r


def converged(nodes):
    ds = [dump(i) for i in nodes]
    if any(d is None for d in ds):
        return False
    c = max(d["commit_index"] for d in ds)
    return all(d["data"] == expected and d["commit_index"] == c and d["last_applied"] == c for d in ds)


def check_members(nodes, want):
    for i in nodes:
        m = wait_for(lambda i=i: (lambda d: d if d and set(int(k) for k in d["members"]) == set(want) else None)(dump(i)),
                     what=f"members узла {i} == {sorted(want)}")
        assert m["majority"] == len(want) // 2 + 1, (i, m["majority"])


def admin(*args, expect_ok=True):
    r = subprocess.run([sys.executable, os.path.join(HERE, "admin.py"), *args], cwd=HERE, env=ENV,
                       capture_output=True, text=True, encoding="utf-8", timeout=120)
    out = (r.stdout + r.stderr).strip()
    print(f"    $ admin.py {' '.join(args)}")
    for line in out.splitlines():
        print(f"      | {line}")
    if expect_ok:
        assert r.returncode == 0, f"admin вернул {r.returncode}"
    return r.returncode, out


def grep_logs(pattern, node=None):
    out = []
    for i in ([node] if node else sorted(CLUSTER)):
        p = os.path.join(RUN, "logs", f"node{i}.log")
        if os.path.exists(p):
            with open(p, encoding="utf-8", errors="replace") as f:
                for line in f:
                    if pattern in line:
                        out.append((i, line.strip()))
    return out


def show_cfg_logs():
    seen = set()
    for i, line in grep_logs("*** CONFIG applied"):
        tail = line[line.index("*** CONFIG"):]
        if (i, tail) not in seen:
            seen.add((i, tail))
    for i, tail in sorted(seen)[:12]:
        print(f"    [node {i}] {tail}")


# ------------------------------------------------------------------ сценарии
def s1(c):
    """Bootstrap."""
    for i in (1, 2, 3):
        c.start(i)
    ld = wait_leader()
    print(f"    лидер: {ld}")
    fill(5, "k")
    for k in ("k1", "k5"):
        assert get(k)["value"] == expected[k]
    wait_for(lambda: converged([1, 2, 3]), what="сходимость")
    check_members([1, 2, 3], [1, 2, 3])
    _, out = admin("members")
    assert "majority = 2" in out and "members (3)" in out
    for i in (1, 2, 3):
        d = dump(i)
        assert d["config_index"] == 1 and d["log_len"] >= 1
    print("    config_index=1 на всех: конфигурация лежит в логе первой записью")


def s2(c):
    """Add node 4."""
    ld = wait_leader()
    fill(30, "p")                                              # лог лидера сожмётся snapshot'ом
    dl = dump(ld)
    print(f"    до add: лидер {ld} snap_idx={dl['snap_idx']} last_idx={dl['last_log_index']}")
    c.start(4, "--joining")
    d4 = dump(4)
    assert d4["is_member"] is False and d4["members"] == {} and d4["log_len"] == 0
    print("    node4 запущен как --joining: members={}, лог пуст, в кворум не входит")
    time.sleep(2 * 4.5)                                        # дольше election timeout: non-member не должен баллотироваться
    d4 = dump(4)
    assert d4["term"] <= dump(ld)["term"] and d4["state"] != "leader", "non-member не должен баллотироваться"
    admin("add", "--id", "4", "--addr", "127.0.0.1:9004")
    check_members([1, 2, 3, 4], [1, 2, 3, 4])
    wait_for(lambda: converged([1, 2, 3, 4]), what="node4 догнал данные")
    assert put("after_add", 1)["type"] == "PUT_OK"
    wait_for(lambda: converged([1, 2, 3, 4]), what="сходимость после add")
    inst = grep_logs("*** INSTALL SNAPSHOT", 4)
    print(f"    node4 догнан {'через INSTALL SNAPSHOT' if inst else 'через AppendEntries'}; "
          f"данные: {len(dump(4)['data'])} ключей == {len(expected)}")
    # kill -9 одного из СТАРЫХ узлов (не лидера): 3 из 4 -> кворум есть
    ld = wait_leader()
    victim = [i for i in (1, 2, 3) if i != ld][0]
    c.kill9(victim)
    r = put("with_one_dead", 2)
    assert r["type"] == "PUT_OK", r
    print(f"    при мёртвом узле {victim} PUT проходит (кворум 3 из 4)")
    c.start(victim)
    wait_for(lambda: converged([1, 2, 3, 4]), what="сходимость после возврата")
    show_cfg_logs()


def s3(c):
    """Remove node 4."""
    wait_leader()
    admin("remove", "--id", "4")
    check_members([1, 2, 3], [1, 2, 3])
    code = c.procs[4].wait(timeout=15)
    c.procs.pop(4)
    print(f"    процесс node4 завершился сам, код {code} (политика exit_on_remove)")
    assert code == 0
    assert put("after_remove4", 3)["type"] == "PUT_OK"
    wait_for(lambda: converged([1, 2, 3]), what="сходимость")
    assert get("k1")["value"] == expected["k1"]
    done = grep_logs("процесс завершён после удаления", 4)
    assert done, "в логе node4 нет сообщения о завершении после удаления"
    print(f"    лог node4: {done[-1][1][-70:]}")


def s4(c):
    """Remove leader."""
    ld = wait_leader()
    rest = [i for i in (1, 2, 3) if i != ld]
    state["removed_leader"] = ld
    t0 = time.time()
    admin("remove", "--id", str(ld))
    code = c.procs[ld].wait(timeout=15)
    c.procs.pop(ld)
    print(f"    процесс бывшего лидера {ld} завершился, код {code}")
    new = wait_leader(among=rest)
    print(f"    новый лидер: {new} (через {time.time() - t0:.1f} с после remove)")
    assert new in rest
    check_members(rest, rest)
    assert put("after_remove_leader", 4)["type"] == "PUT_OK"
    assert get("after_remove_leader")["value"] == 4
    wait_for(lambda: converged(rest), what="сходимость оставшихся")
    for k in ("k1", "p10"):
        if k in expected:
            assert get(k)["value"] == expected[k]
    print(f"    клиенты работают после failover; members={rest}, majority=2")
    show_cfg_logs()


def s5(c):
    """Рестарт после add: members из лога/snapshot'а, а не из CLI."""
    old = state["removed_leader"]
    rest = [i for i in (1, 2, 3) if i != old]
    # вернуть бывшего лидера: процесс стартует как non-member (диск помнит, что его удалили)
    c.start(old)
    d = dump(old)
    assert d["is_member"] is False, "после удаления узел при рестарте остаётся non-member"
    print(f"    узел {old} перезапущен со старым диском: is_member=False (конфигурация из его лога)")
    admin("add", "--id", str(old), "--addr", f"127.0.0.1:900{old}")
    c.start(4)                                                 # без --joining: диск уже есть
    assert dump(4)["is_member"] is False
    admin("add", "--id", "4", "--addr", "127.0.0.1:9004")
    check_members([1, 2, 3, 4], [1, 2, 3, 4])
    fill(25, "r")
    wait_for(lambda: converged([1, 2, 3, 4]), what="сходимость на 4 узлах")
    snaps = {i: dump(i)["snap_idx"] for i in (1, 2, 3, 4)}
    print(f"    перед рестартом: snap_idx={snaps}, members={{1,2,3,4}}")
    # рестарт ВСЕХ с заведомо неверным CLI: он обязан игнорироваться
    c.kill_all()
    time.sleep(0.5)
    bad = "1=127.0.0.1:9001,9=127.0.0.1:9009"
    for i in (1, 2, 3, 4):
        c.start(i, "--initial-members", bad, "--peers", bad)
    wait_leader()
    for i in (1, 2, 3, 4):
        m = members_of(i)
        assert set(m) == {1, 2, 3, 4}, (i, m)
        assert dump(i)["majority"] == 3
    print("    после рестарта members={1,2,3,4}, majority=3 на всех - восстановлены с диска, CLI проигнорирован")
    starts = [l for _, l in grep_logs("СТАРТ С ДИСКА")][-4:]
    for l in starts[:2]:
        print(f"    {l[l.index('[node'):][:150]}")
    assert any(v > 0 for v in snaps.values()), "хотя бы у одного узла должен быть snapshot (members внутри)"
    from_snap = [i for i in (1, 2, 3, 4) if dump(i)["snap_idx"] > 0]
    print(f"    узлы со snapshot'ом (members восстановлены из него): {from_snap}")
    wait_for(lambda: converged([1, 2, 3, 4]), what="сходимость после полного рестарта")
    assert put("after_full_restart", 5)["type"] == "PUT_OK"
    assert get("k1")["value"] == expected["k1"]
    print("    PUT/GET работают на конфигурации из 4 узлов")


def s6(c):
    """Защита от опасного remove."""
    wait_leader()
    admin("remove", "--id", "4")
    check_members([1, 2, 3], [1, 2, 3])
    c.procs[4].wait(timeout=15)
    c.procs.pop(4)
    ld = wait_leader()
    f1, f2 = [i for i in (1, 2, 3) if i != ld]
    c.kill9(f1)
    time.sleep(4.0)                                            # > ALIVE_WINDOW: лидер видит, что f1 не отвечает
    code, out = admin("remove", "--id", str(f2), expect_ok=False)
    assert code != 0 and "unsafe_remove" in out, out
    assert set(members_of(ld)) == {1, 2, 3}, "конфигурация не должна измениться"
    print(f"    remove живого {f2} при мёртвом {f1} отклонён: после него кворум {2} недостижим")
    code, out = admin("add", "--id", str(f2), "--addr", f"127.0.0.1:900{f2}", expect_ok=True)   # уже член
    assert "уже член" in out
    c.start(f1)
    wait_for(lambda: converged([1, 2, 3]), what="сходимость после возврата")


SCENARIOS = {1: ("Bootstrap: 3 узла", s1), 2: ("Add: 4-й узел", s2), 3: ("Remove: удаление узла 4", s3),
             4: ("Remove лидера", s4), 5: ("Рестарт после add (members из лога/snapshot'а)", s5),
             6: ("Защита от опасного remove", s6)}

if __name__ == "__main__":
    chosen = [int(x) for x in sys.argv[1:]] or sorted(SCENARIOS)
    c = Cluster()
    failed = []
    try:
        for n in chosen:
            name, fn = SCENARIOS[n]
            print(f"\n=== Сценарий {n}: {name}", flush=True)
            try:
                fn(c)
                print("  -> PASS", flush=True)
            except AssertionError as e:
                print(f"  -> FAIL: {e}", flush=True)
                failed.append(n)
    finally:
        c.kill_all()
    print("\nИтог:", "все сценарии пройдены" if not failed else f"провалены: {failed}")
    sys.exit(1 if failed else 0)
