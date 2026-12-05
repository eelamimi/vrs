#!/usr/bin/env python3
"""
Управление составом кластера (Lab 7). Все операции идут ЧЕРЕЗ ЛИДЕРА и проходят commit.

    python admin.py members                                   # текущая конфигурация (через лидера)
    python admin.py add --id 4 --addr 127.0.0.1:9004          # добавить узел
    python admin.py remove --id 2                             # удалить узел
    python admin.py remove --id 3 --force                     # удалить, даже если это опасно

Общие параметры:
    --contacts 1=127.0.0.1:9001,2=...   где искать лидера (любые живые узлы; по умолчанию 1-4 на 9001-9004).
                                        Адреса остальных членов клиент узнаёт у самого кластера.
    --timeout 30                        сколько ждать лидера / догона learner'а

Как работает add (рекомендуемый порядок из задания):
    1. найти лидера (MEMBERS) и убедиться, что узла ещё нет в members;
    2. health-check: новый процесс должен отвечать (запущен с --joining);
    3. ADD_LEARNER: лидер начинает реплицировать лог новому узлу, но в кворум его НЕ считает;
       ждём, пока lag <= --max-lag  (автоматическое ожидание догона);
    4. CHANGE_CONFIG с members = old + {new}; ждём commit и apply.
remove: CHANGE_CONFIG с members = old - {id}; лидер отказывает, если после удаления живых узлов
    не хватает на кворум новой конфигурации (unsafe_remove; обход - --force).
"""
import argparse
import json
import sys
import time

import client as cl

DEFAULT_CONTACTS = "1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003,4=127.0.0.1:9004"


def parse_members(s):
    out = {}
    for item in s.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" in item:
            nid, addr = item.split("=", 1)
        else:
            nid, port = item.split(":", 1)
            addr = f"127.0.0.1:{port}"
        out[int(nid)] = addr
    return out


def to_tuple(addr):
    host, port = addr.rsplit(":", 1)
    return host, int(port)


class Admin:
    def __init__(self, contacts, timeout):
        self.addrs = list(dict.fromkeys(contacts.values()))
        self.timeout = timeout

    def _refresh_addrs(self):
        """Дополнить список адресов членами, о которых знает кластер (узел 4 мог стать лидером)."""
        for a in list(self.addrs):
            r = cl.send(to_tuple(a), {"type": "DUMP"}, timeout=1.0)
            if r:
                for addr in r.get("members", {}).values():
                    if addr not in self.addrs:
                        self.addrs.append(addr)

    def call(self, msg, retries=None, quiet=False):
        """Отправить msg лидеру; при смене лидера/выборах повторять до таймаута."""
        t_end = time.time() + self.timeout
        last = {"type": "ERROR", "error": "no_leader", "message": "лидер не найден"}
        first = True
        while time.time() < t_end:
            self._refresh_addrs()
            for a in list(self.addrs):
                r = cl.send(to_tuple(a), msg, timeout=self.timeout)
                if r is None:
                    continue
                if r.get("type") != "ERROR":
                    return r
                last = r
                if r.get("error") == "not_leader":
                    ladr = r.get("leader_addr")
                    if ladr:
                        if ladr not in self.addrs:
                            self.addrs.append(ladr)
                        r2 = cl.send(to_tuple(ladr), msg, timeout=self.timeout)
                        if r2 is not None and r2.get("type") != "ERROR":
                            return r2
                        if r2 is not None:
                            last = r2
                            if r2.get("error") not in ("not_leader", "leader_changed", "not_ready",
                                                       "leader_not_ready"):
                                return r2
                    continue
                if r.get("error") in ("leader_changed", "not_ready", "leader_not_ready", "timeout"):
                    continue
                return r                                    # осмысленный отказ (unsafe_remove, ...) - не повторяем
            if not quiet and first:
                print(f"  лидер ещё не найден ({last.get('error')}), жду выборов...")
                first = False
            time.sleep(0.7)
        return last


def fmt_members(m):
    return ", ".join(f"{i}={m[i]}" for i in sorted(m))


def cmd_members(adm, a):
    r = adm.call({"type": "MEMBERS"})
    if r.get("type") != "MEMBERS_OK":
        sys.exit(f"ОШИБКА: {r.get('error')}: {r.get('message')}")
    members = {int(k): v for k, v in r["members"].items()}
    print(f"лидер: {r['leader']} (term {r['term']})")
    print(f"members ({len(members)}): {fmt_members(members)}")
    print(f"majority = {r['majority']}, config_index = {r['config_index']}, "
          f"commit_index = {r['commit_index']}")
    if r.get("learners"):
        print(f"learners (догоняют, в кворум не входят): {fmt_members({int(k): v for k, v in r['learners'].items()})}")
    for nid in sorted(members):
        d = cl.send(to_tuple(members[nid]), {"type": "DUMP"}, timeout=1.0)
        if d:
            print(f"  узел {nid}: {d['state']:9} term={d['term']} last_idx={d['last_log_index']} "
                  f"commit={d['commit_index']} applied={d['last_applied']}")
        else:
            print(f"  узел {nid}: НЕДОСТУПЕН")


def cmd_add(adm, a):
    nid, addr = a.id, a.addr
    r = adm.call({"type": "MEMBERS"})
    if r.get("type") != "MEMBERS_OK":
        sys.exit(f"ОШИБКА: {r.get('error')}: {r.get('message')}")
    members = {int(k): v for k, v in r["members"].items()}
    print(f"текущая конфигурация: {fmt_members(members)} (majority={r['majority']}), лидер {r['leader']}")
    if nid in members:
        if members[nid] == addr:
            print(f"узел {nid} уже член кластера - ничего не делаю")
            return
        sys.exit(f"ОШИБКА: узел {nid} уже член с другим адресом {members[nid]}")

    # 2. health-check нового узла
    if not a.no_health_check:
        d = cl.send(to_tuple(addr), {"type": "DUMP"}, timeout=2.0)
        if not d:
            sys.exit(f"ОШИБКА: узел {nid} не отвечает на {addr}. Запустите его:\n"
                     f"    python node.py {nid} --joining --addr {addr}")
        print(f"health-check: узел {nid} отвечает (term={d['term']}, log_len={d['log_len']}, "
              f"в members: {d['is_member']})")

    # 3. learner + ожидание догона
    t_end = time.time() + a.timeout
    print(f"регистрирую узел {nid} как learner и жду догона (lag <= {a.max_lag})...")
    caught_up = False
    while time.time() < t_end:
        r = adm.call({"type": "ADD_LEARNER", "id": nid, "addr": addr}, quiet=True)
        if r.get("type") != "LEARNER_OK":
            sys.exit(f"ОШИБКА: {r.get('error')}: {r.get('message')}")
        lag = r["lag"]
        print(f"  lag = {lag if lag is not None else 'узел не отвечает'} "
              f"(match_index={r['match_index']}, last_log_index={r['last_log_index']})")
        if r.get("already_member") or (lag is not None and lag <= a.max_lag):
            caught_up = True
            break
        time.sleep(0.7)
    if not caught_up and not a.force:
        sys.exit("ОШИБКА: узел не догнал лидера за отведённое время (--force добавит его всё равно)")
    # 4. CHANGE_CONFIG
    new = dict(members)
    new[nid] = addr
    r = adm.call({"type": "CHANGE_CONFIG", "force": a.force,
                  "members": [{"id": i, "addr": new[i]} for i in sorted(new)]})
    if r.get("type") != "CONFIG_OK":
        sys.exit(f"ОШИБКА: {r.get('error')}: {r.get('message')}")
    m = {int(k): v for k, v in r["members"].items()}
    print(f"OK: узел {nid} добавлен (CHANGE_CONFIG idx={r['index']}). "
          f"members={sorted(m)}, majority={r['majority']}")


def cmd_remove(adm, a):
    r = adm.call({"type": "MEMBERS"})
    if r.get("type") != "MEMBERS_OK":
        sys.exit(f"ОШИБКА: {r.get('error')}: {r.get('message')}")
    members = {int(k): v for k, v in r["members"].items()}
    print(f"текущая конфигурация: {fmt_members(members)} (majority={r['majority']}), лидер {r['leader']}")
    if a.id not in members:
        print(f"узла {a.id} нет в members - ничего не делаю")
        return
    new = {i: v for i, v in members.items() if i != a.id}
    if not new:
        sys.exit("ОШИБКА: нельзя удалить последний узел кластера")
    if a.id == r["leader"]:
        print(f"удаляется ТЕКУЩИЙ ЛИДЕР {a.id}: после commit он сложит полномочия, будут выборы среди {sorted(new)}")
    r = adm.call({"type": "CHANGE_CONFIG", "force": a.force,
                  "members": [{"id": i, "addr": new[i]} for i in sorted(new)]})
    if r.get("type") != "CONFIG_OK":
        sys.exit(f"ОШИБКА: {r.get('error')}: {r.get('message')}")
    m = {int(k): v for k, v in r["members"].items()}
    print(f"OK: узел {a.id} удалён (CHANGE_CONFIG idx={r['index']}). "
          f"members={sorted(m)}, majority={r['majority']}")


def main():
    ap = argparse.ArgumentParser(description="Управление членством кластера")
    ap.add_argument("--contacts", default=DEFAULT_CONTACTS)
    ap.add_argument("--timeout", type=float, default=30.0)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("members")
    p = sub.add_parser("add")
    p.add_argument("--id", type=int, required=True)
    p.add_argument("--addr", required=True, help="host:port нового узла")
    p.add_argument("--max-lag", type=int, default=5, help="допустимое отставание learner'а (записей)")
    p.add_argument("--no-health-check", action="store_true")
    p.add_argument("--force", action="store_true", help="не требовать догона learner'а")
    p = sub.add_parser("remove")
    p.add_argument("--id", type=int, required=True)
    p.add_argument("--force", action="store_true", help="игнорировать защиту unsafe_remove")
    a = ap.parse_args()
    adm = Admin(parse_members(a.contacts), a.timeout)
    {"members": cmd_members, "add": cmd_add, "remove": cmd_remove}[a.cmd](adm, a)


if __name__ == "__main__":
    main()
