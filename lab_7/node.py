#!/usr/bin/env python3
"""
Lab 7. Изменение членства кластера (AddMember / RemoveMember). Развитие Lab 6.

Запуск:
    # bootstrap первого запуска кластера (initial-members нужны ТОЛЬКО на пустом диске):
    python node.py 1 --initial-members 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003
    python node.py 2 ...  (те же --initial-members, у всех узлов одинаковые!)
    python node.py 1                      # то же самое: по умолчанию кластер 1,2,3 на портах 9001-9003

    # новый узел (ещё не член кворума; догоняет лог как learner):
    python node.py 4 --joining --addr 127.0.0.1:9004 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002
    python admin.py add --id 4 --addr 127.0.0.1:9004

    # любой рестарт: список членов берётся из лога/snapshot'а, а не из CLI:
    python node.py 4

Что добавлено относительно Lab 6:
  * Конфигурация members = {id: "host:port"} - часть реплицируемого состояния. Меняется ТОЛЬКО
    записью лога {op: CHANGE_CONFIG, members: [{id, addr}, ...]} и только при apply (после commit).
    Хранится в логе и в snapshot'е; CLI-список используется лишь при самом первом запуске.
  * Bootstrap: на пустом диске узел сам пишет в лог запись index=1, term=0 (CHANGE_CONFIG с
    bootstrap=true) и считает её закоммиченной. Запись ДЕТЕРМИНИРОВАНА, поэтому у всех узлов
    начального кластера она побайтно одинакова (иначе нарушился бы Log Matching) -
    --initial-members у них должны совпадать.
  * majority = len(members)//2 + 1 (пересчитывается при apply). Используется в: commit_index
    (match_index считается только от членов), выборах (голоса только от членов, кандидат обязан
    быть членом), подтверждении лидерства для GET.
  * Политика non-member: узел, которого нет в members, НЕ начинает выборы и не голосует за
    кандидатов-не-членов; AppendEntries принимает (так learner догоняет лог).
  * Learner: перед добавлением лидер реплицирует лог новому узлу (ADD_LEARNER), узел не входит в
    кворум. CHANGE_CONFIG на добавление отклоняется, пока learner не догнал (lag <= LEARNER_MAX_LAG).
  * Изменение по одному узлу за раз (single-server change) + запрет второго CHANGE_CONFIG, пока
    предыдущий не закоммичен + запрет, пока лидер не закоммитил запись своего term. Это
    гарантирует, что любые два большинства соседних конфигураций пересекаются.
  * Защита от опасного remove: если после удаления живых членов (по свежим ответам) меньше
    нового кворума - отказ (unsafe_remove), если не указан force. Пустая конфигурация запрещена.
  * Удалённый узел узнаёт об этом из лога (лидер ещё DRAIN_SECONDS досылает ему записи) и, по
    умолчанию, завершает процесс. Удаление самого лидера: он дожимает commit до followers, затем
    уходит; остальные выбирают нового лидера.

Сообщения (дополнительно к Lab 6):
    MEMBERS {}                            -> MEMBERS_OK {members, majority, config_index, leader, learners}
    ADD_LEARNER {id, addr}                -> LEARNER_OK {lag, reachable, ...}  (идемпотентно, им же опрашивают догон)
    CHANGE_CONFIG {members, force?}       -> CONFIG_OK {index, members, majority} | ERROR(...)
"""
import argparse
import copy
import json
import logging
import os
import random
import socket
import threading
import time

from storage import Storage

T0 = time.time()
HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DATA_ROOT = os.path.join(HERE, "..", "temp")

HEARTBEAT_INTERVAL = 0.5
ELECTION_TIMEOUT = (2.5, 4.5)
RPC_TIMEOUT = 1.0
PUT_TIMEOUT = 5.0
MAX_BATCH = 50
SNAPSHOT_THRESHOLD = 50
METRICS_INTERVAL_SEC = 3.0

LEARNER_MAX_LAG = 10        # learner считается догнавшим, если отстаёт не более чем на N записей
ALIVE_WINDOW = 3.0          # peer "жив", если отвечал лидеру за последние N секунд
DRAIN_SECONDS = 3.0         # столько лидер ещё досылает записи удалённому узлу
INF = 10 ** 9               # majority пустой конфигурации: commit невозможен

DEFAULT_INITIAL = "1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003"


def parse_addr(s):
    host, port = s.rsplit(":", 1)
    return host, int(port)


def parse_members(s):
    """'1=127.0.0.1:9001,2=127.0.0.1:9002' (или короткая форма '1:9001') -> {1: '127.0.0.1:9001', ...}"""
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
        parse_addr(addr)                       # валидация
        out[int(nid)] = addr
    return out


def members_to_list(members):
    return [{"id": i, "addr": members[i]} for i in sorted(members)]


class Node:
    def __init__(self, node_id, node_dir, initial_members=None, contacts=None, joining=False,
                 snapshot_threshold=SNAPSHOT_THRESHOLD, metrics_interval=METRICS_INTERVAL_SEC,
                 exit_on_remove=True, listen_addr=None):
        self.node_id = node_id
        self.snapshot_threshold = snapshot_threshold
        self.metrics_interval = metrics_interval
        self.exit_on_remove = exit_on_remove
        self.joining = joining

        # --- конфигурация (часть реплицируемого состояния)
        self.members = {}              # id -> "host:port"; меняется ТОЛЬКО в apply CHANGE_CONFIG
        self.majority = INF            # пересчитывается вместе с members
        self.config_index = 0          # индекс записи лога, давшей текущую конфигурацию
        self.addr_book = {}            # id -> (host, port): кого мы умеем набрать (members + контакты + learners)
        self.learners = {}             # только лидер: id -> addr (догоняют, но не в кворуме)
        self.draining = {}             # только лидер: id -> {until, index} (удалённые, которым ещё досылаем)
        self.replicators = {}          # только лидер: peer -> Event (поток репликации жив)
        self.last_ack = {}             # только лидер: peer -> время последнего ответа
        self.retiring = False          # лидер применил собственное удаление и "передаёт дела"
        self.removed = False           # этот узел удалён из кластера

        # --- snapshot (в памяти)
        self.snap_idx = 0
        self.snap_term = 0
        self.snap_data = {"state": {}, "last_req": {}, "members": {}}
        self.snapshots_taken = 0
        self.snapshots_installed = 0

        # --- volatile
        self.state = {}
        self.last_req = {}
        self.req_map = {}
        self.last_applied = 0
        self.role = "follower"
        self.leader_id = None
        self.next_index = {}
        self.match_index = {}
        self.noop_index = 0

        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.last_heartbeat = time.time()
        self.election_timeout = random.uniform(*ELECTION_TIMEOUT)
        self.crash_point = None
        self.recovery_ms = 0.0
        self.ready_ms = None

        # --- persistent
        self.node_dir = node_dir
        t0 = time.time()
        self.storage = Storage(node_dir)
        saved = self.storage.load()
        self.term = saved["current_term"]
        self.voted_for = saved["voted_for"]
        self.log = saved["log"]
        snap = saved["snapshot"]
        if snap:
            self.snap_idx = snap["last_included_index"]
            self.snap_term = snap["last_included_term"]
            self.snap_data = {"state": copy.deepcopy(snap["state"]),
                              "last_req": copy.deepcopy(snap["last_req"]),
                              "members": dict(snap["members"])}
            self.state = copy.deepcopy(snap["state"])
            self.last_req = copy.deepcopy(snap["last_req"])
            self.last_applied = self.snap_idx
            self._set_members(snap["members"])
        self.commit_index = saved["commit_index"]

        for nid, addr in (contacts or {}).items():       # контакты нужны только чтобы знать, КУДА стучаться
            self.addr_book.setdefault(nid, parse_addr(addr))

        fresh = not self.log and self.snap_idx == 0
        self.bootstrapped = False
        if fresh and not joining:
            if not initial_members:
                raise ValueError(f"узел {node_id}: диск пуст, а --initial-members не задан "
                                 f"(для нового узла в работающем кластере используйте --joining)")
            if node_id not in initial_members:
                raise ValueError(f"узла {node_id} нет в --initial-members {sorted(initial_members)}; "
                                 f"для добавления в работающий кластер используйте --joining")
            self._bootstrap(initial_members)
        elif self.snap_idx == 0 and self.log and self.log[0]["command"].get("bootstrap"):
            self.commit_index = max(self.commit_index, 1)     # bootstrap-запись закоммичена по определению

        self._rebuild_req_map()
        self._recover(t0)                      # здесь members восстанавливаются из snapshot'а + лога
        # адрес прослушивания: --addr > members из лога > initial-members > 127.0.0.1:900<id>
        self.listen_addr = listen_addr or self.members.get(node_id) or \
            (initial_members or {}).get(node_id) or f"127.0.0.1:{9000 + node_id}"
        self.port = parse_addr(self.listen_addr)[1]

    # ------------------------------------------------------------ конфигурация
    @property
    def peers(self):
        """Peer'ы для кворума: члены конфигурации, кроме нас самих."""
        return [i for i in sorted(self.members) if i != self.node_id]

    def _set_members(self, members):
        """Под self.lock (или в конструкторе). Заменяет конфигурацию и пересчитывает majority."""
        self.members = {int(k): v for k, v in members.items()}
        self.majority = len(self.members) // 2 + 1 if self.members else INF
        for i, a in self.members.items():
            self.addr_book[i] = parse_addr(a)

    def _bootstrap(self, initial_members):
        """Пустой диск: первая запись лога = начальная конфигурация (одинаковая у всех узлов)."""
        entry = {"term": 0, "index": 1,
                 "command": {"op": "CHANGE_CONFIG", "bootstrap": True,
                             "members": members_to_list(initial_members)}}
        self.log.append(entry)
        self.storage.append_entries([entry])
        self.commit_index = 1
        self.storage.save_commit(1)
        self.bootstrapped = True

    def _apply_config(self, members_list, idx, quiet):
        """Применение закоммиченной CHANGE_CONFIG (из apply_committed). Под self.lock."""
        old = dict(self.members)
        self._set_members({m["id"]: m["addr"] for m in members_list})
        self.config_index = idx
        if quiet:                          # replay при старте: побочные эффекты не нужны
            return
        self.log_msg(f"*** CONFIG applied (idx={idx}) *** members={sorted(self.members)} "
                     f"majority={self.majority} (было {sorted(old)})")
        if self.role == "leader":
            self._leader_config_changed(old, self.members, idx)
        if self.node_id in old and self.node_id not in self.members and self.role != "leader":
            self._on_self_removed()

    # ------------------------------------------------------------ логирование / метрики
    def log_msg(self, text):
        logging.info("[node %d | term %d | %-9s | last_idx=%d commit=%d applied=%d snap=%d] %s",
                     self.node_id, self.term, self.role, self.last_log_index(),
                     self.commit_index, self.last_applied, self.snap_idx, text)

    def metrics_line(self):
        with self.lock:
            s = (f"METRICS node={self.node_id} role={self.role} term={self.term} "
                 f"members={sorted(self.members)} majority={self.majority} cfg_idx={self.config_index} "
                 f"log_len={len(self.log)} last_idx={self.last_log_index()} "
                 f"commit={self.commit_index} applied={self.last_applied} "
                 f"snap_idx={self.snap_idx} snapshots={self.snapshots_taken}+{self.snapshots_installed}inst "
                 f"keys={len(self.state)} recovery_ms={self.recovery_ms}")
            if self.role == "leader" and self.match_index:
                last = self.last_log_index()
                tg = sorted(set(self.peers) | set(self.learners))
                lags = {p: last - self.match_index.get(p, 0) for p in tg}
                if lags:
                    s += f" max_lag={max(lags.values())} lag={lags}"
                if self.learners:
                    s += f" learners={sorted(self.learners)}"
            return s

    def metrics_loop(self):
        path = os.path.join(self.node_dir, "metrics.log")
        while True:
            line = self.metrics_line()
            logging.info(line)
            try:
                with open(path, "a", encoding="utf-8") as f:
                    f.write(time.strftime("%H:%M:%S ") + line + "\n")
            except OSError:
                pass
            time.sleep(self.metrics_interval)

    def _recover(self, t0):
        replay_from = self.last_applied
        self.apply_committed(quiet=True)
        self.recovery_ms = round((time.time() - t0) * 1000, 2)
        st = self.storage.stats
        if self.bootstrapped:
            kind = "BOOTSTRAP (members из --initial-members записаны первой записью лога)"
        elif self.joining and not self.log and self.snap_idx == 0:
            kind = "JOINING (пустой диск, members узнаем от лидера)"
        else:
            kind = "С ДИСКА (members восстановлены из лога/snapshot'а, CLI-список проигнорирован)"
        logging.info("[node %d] СТАРТ %s: data_dir=%s term=%d snapshot_idx=%d log_len=%d last_idx=%d "
                     "commit=%d applied=%d (из snapshot %d, из лога %d) MEMBERS=%s majority=%s "
                     "RECOVERY=%.1f мс", self.node_id, kind, self.node_dir, self.term, self.snap_idx,
                     len(self.log), self.last_log_index(), self.commit_index, self.last_applied,
                     replay_from, self.last_applied - replay_from, sorted(self.members),
                     self.majority if self.members else "-", self.recovery_ms)
        if self.members and self.node_id not in self.members:
            logging.info("[node %d] этого узла НЕТ в members - работаю как non-member "
                         "(не участвую в выборах, принимаю записи лидера)", self.node_id)
        if st["meta_corrupt"]:
            logging.warning("[node %d] meta.json повреждён - term/votedFor сброшены", self.node_id)
        if st["snapshot_corrupt"]:
            logging.warning("[node %d] snapshot.json повреждён - игнорирую", self.node_id)

    # ------------------------------------------------------------ сохранение
    def _save_meta(self):
        self.storage.save_hard_state(self.term, self.voted_for)

    def _save_commit(self):
        self.storage.save_commit(self.commit_index)

    # ------------------------------------------------------------ сеть
    def send(self, peer_id, msg, timeout=RPC_TIMEOUT):
        addr = self.addr_book.get(peer_id)
        if addr is None:
            return None
        try:
            with socket.create_connection(addr, timeout=timeout) as s:
                s.settimeout(timeout)
                s.sendall((json.dumps(msg) + "\n").encode("utf-8"))
                line = s.makefile("r", encoding="utf-8").readline()
            return json.loads(line) if line else None
        except (OSError, ValueError):
            return None

    def broadcast(self, msg, targets=None):
        """Параллельная рассылка. По умолчанию - только членам конфигурации (кроме нас)."""
        targets = list(self.peers if targets is None else targets)
        results = {}

        def worker(pid):
            results[pid] = self.send(pid, msg)

        threads = [threading.Thread(target=worker, args=(pid,), daemon=True) for pid in targets]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        return results

    # ------------------------------------------------------------ лог с учётом snapshot
    def last_log_index(self):
        return self.snap_idx + len(self.log)

    def last_log_term(self):
        return self.log[-1]["term"] if self.log else self.snap_term

    def term_at(self, index):
        if index == 0:
            return 0
        if index == self.snap_idx:
            return self.snap_term
        if self.snap_idx < index <= self.last_log_index():
            return self.log[index - self.snap_idx - 1]["term"]
        return None

    def entry_at(self, index):
        if self.snap_idx < index <= self.last_log_index():
            return self.log[index - self.snap_idx - 1]
        return None

    def _rebuild_req_map(self):
        self.req_map = {}
        for e in self.log:
            c = e["command"]
            if c.get("client_id") is not None:
                self.req_map[(c["client_id"], c["req_id"])] = e["index"]

    def append_command(self, command):
        entry = {"term": self.term, "index": self.last_log_index() + 1, "command": command}
        self.log.append(entry)
        self.storage.append_entries([entry])
        if command.get("client_id") is not None:
            self.req_map[(command["client_id"], command["req_id"])] = entry["index"]
        return entry

    def apply_committed(self, quiet=False):
        """Под self.lock. last_req и members меняются ТОЛЬКО здесь (и при установке snapshot'а)."""
        while self.last_applied < self.commit_index:
            entry = self.entry_at(self.last_applied + 1)
            if entry is None:
                self.log_msg(f"ОШИБКА: нет записи {self.last_applied + 1} для apply")
                break
            cmd = entry["command"]
            idx = entry["index"]
            if cmd["op"] == "PUT":
                cid, rid = cmd["client_id"], cmd["req_id"]
                sess = self.last_req.get(cid)
                if sess and rid <= sess["req_id"]:
                    if not quiet:
                        self.log_msg(f"APPLY idx={idx} PUT {cmd['key']}: дубликат "
                                     f"({cid}, {rid}) - эффект пропущен")
                else:
                    self.state[cmd["key"]] = cmd["value"]
                    self.last_req[cid] = {"req_id": rid, "index": idx,
                                          "term": entry["term"], "key": cmd["key"]}
                    if not quiet:
                        self.log_msg(f"APPLY idx={idx} PUT {cmd['key']} -> "
                                     f"state[{cmd['key']}]={cmd['value']!r} (client {cid}, req {rid})")
            elif cmd["op"] == "CHANGE_CONFIG":
                self.last_applied += 1          # сначала сдвигаем, чтобы побочные эффекты видели актуальный applied
                self._apply_config(cmd["members"], idx, quiet)
                continue
            elif not quiet:
                self.log_msg(f"APPLY idx={idx} {cmd['op']}")
            self.last_applied += 1

    # ------------------------------------------------------------ snapshot
    def maybe_snapshot(self):
        if self.last_applied <= self.snap_idx or len(self.log) < self.snapshot_threshold:
            return
        idx = self.last_applied
        term = self.term_at(idx)
        if term is None:
            return
        old_len = len(self.log)
        data = {"state": copy.deepcopy(self.state), "last_req": copy.deepcopy(self.last_req),
                "members": dict(self.members)}
        self.storage.save_snapshot(idx, term, data["state"], data["last_req"], data["members"])
        self.log = self.log[idx - self.snap_idx:]
        self.storage.compact_log(self.log, idx)
        self.snap_idx, self.snap_term, self.snap_data = idx, term, data
        self.snapshots_taken += 1
        self._rebuild_req_map()
        self.log_msg(f"*** SNAPSHOT *** last_included_index={idx} last_included_term={term} "
                     f"ключей={len(data['state'])} members={sorted(data['members'])} "
                     f"log_len {old_len} -> {len(self.log)}")

    def _after_apply(self):
        self.apply_committed()
        self.maybe_snapshot()
        self.cond.notify_all()

    def on_install_snapshot(self, msg):
        with self.lock:
            def reply(success, match=0):
                return {"type": "INSTALL_SNAPSHOT_REPLY", "term": self.term, "from_id": self.node_id,
                        "success": success, "match_index": match}

            if msg["term"] < self.term:
                return reply(False)
            if msg["term"] > self.term:
                self.term = msg["term"]
                self.voted_for = None
                self._save_meta()
            if self.role != "follower":
                self.cond.notify_all()
            self.role = "follower"
            self.leader_id = msg["leader_id"]
            self.last_heartbeat = time.time()

            idx, sterm = msg["last_included_index"], msg["last_included_term"]
            if idx <= self.commit_index:
                return reply(True, idx)

            if idx <= self.last_log_index() and self.term_at(idx) == sterm:
                remaining = self.log[idx - self.snap_idx:]
            else:
                remaining = []
            state, last_req = copy.deepcopy(msg["state"]), copy.deepcopy(msg["last_req"])
            members = {int(k): v for k, v in (msg.get("members") or {}).items()}
            self.storage.save_snapshot(idx, sterm, state, last_req, members)
            self.log = remaining
            self.storage.compact_log(self.log, idx)
            self.snap_idx, self.snap_term = idx, sterm
            self.snap_data = {"state": copy.deepcopy(state), "last_req": copy.deepcopy(last_req),
                              "members": dict(members)}
            self.state, self.last_req = state, last_req
            was_member = self.node_id in self.members
            if members:
                self._set_members(members)
                self.config_index = idx
            self.commit_index = idx
            self._save_commit()
            self.last_applied = idx
            self.snapshots_installed += 1
            self._rebuild_req_map()
            self.log_msg(f"*** INSTALL SNAPSHOT *** от лидера {msg['leader_id']}: "
                         f"last_included_index={idx} term={sterm} members={sorted(self.members)}, "
                         f"хвост лога сохранён: {len(remaining)}")
            if was_member and self.members and self.node_id not in self.members:
                self._on_self_removed()
            self._after_apply()
            return reply(True, idx)

    # ------------------------------------------------------------ term / роли
    def _step_down(self, term, leader=None):
        with self.lock:
            if term > self.term:
                self.term = term
                self.voted_for = None
                self._save_meta()
            was = self.role
            self.role = "follower"
            if leader is not None:
                self.leader_id = leader
            self.last_heartbeat = time.time()
            self.cond.notify_all()
        if was != "follower":
            self.log_msg(f"перешёл в follower (term {term})")

    # ------------------------------------------------------------ выборы (кворум = majority от members)
    def start_election(self):
        with self.lock:
            if self.role == "leader" or self.node_id not in self.members:
                return                                  # non-member не баллотируется
            self.term += 1
            self.role = "candidate"
            self.voted_for = self.node_id
            self.leader_id = None
            self._save_meta()
            my_term = self.term
            need = self.majority
            msg = {"type": "REQUEST_VOTE", "term": my_term, "candidate_id": self.node_id,
                   "last_log_index": self.last_log_index(), "last_log_term": self.last_log_term()}
        self.log_msg("начинаю выборы")
        replies = self.broadcast(msg)                   # только членам конфигурации
        votes = 1
        for r in replies.values():
            if not r:
                continue
            if r.get("term", 0) > my_term:
                self._step_down(r["term"])
                return
            if r.get("granted"):
                votes += 1
        with self.lock:
            if self.role == "candidate" and self.term == my_term and votes >= need:
                self._become_leader()
            else:
                self.log_msg(f"выборы не выиграны: голосов {votes}, нужно {need} "
                             f"(members={sorted(self.members)})")
                if self.role == "candidate":
                    self.role = "follower"

    def _become_leader(self):
        """Под self.lock."""
        self.role = "leader"
        self.leader_id = self.node_id
        self.retiring = False
        self.next_index, self.match_index, self.last_ack = {}, {}, {}
        self.replicators, self.learners, self.draining = {}, {}, {}
        noop = self.append_command({"op": "NOOP"})
        self.noop_index = noop["index"]
        self.log_msg(f"*** Я ЛИДЕР *** (members={sorted(self.members)}, majority={self.majority}, "
                     f"NOOP idx={self.noop_index})")
        for p in self.peers:
            self._ensure_replicator(p)
        self._advance_commit()

    def on_request_vote(self, msg):
        with self.lock:
            cand = msg["candidate_id"]
            if cand not in self.members:
                # кандидат не член (удалён / ещё не добавлен): игнорируем и term НЕ повышаем,
                # иначе удалённый узел может разваливать живой кластер
                self.log_msg(f"REQUEST_VOTE от {cand}: не член конфигурации {sorted(self.members)} - отказ")
                return {"type": "REQUEST_VOTE_REPLY", "term": self.term, "granted": False}
            if msg["term"] < self.term:
                return {"type": "REQUEST_VOTE_REPLY", "term": self.term, "granted": False}
            changed = False
            if msg["term"] > self.term:
                self.term = msg["term"]
                self.voted_for = None
                changed = True
                if self.role != "follower":
                    self.role = "follower"
                    self.cond.notify_all()
            up_to_date = (msg["last_log_term"], msg["last_log_index"]) >= \
                         (self.last_log_term(), self.last_log_index())
            granted = up_to_date and self.voted_for in (None, cand)
            if granted:
                if self.voted_for != cand:
                    changed = True
                self.voted_for = cand
                self.last_heartbeat = time.time()
            if changed:
                self._save_meta()
            self.log_msg(f"REQUEST_VOTE от {cand} (term {msg['term']}, "
                         f"его лог {msg['last_log_term']}/{msg['last_log_index']}): "
                         f"{'ГОЛОС ОТДАН' if granted else 'отказ'}")
            return {"type": "REQUEST_VOTE_REPLY", "term": self.term, "granted": granted}

    # ------------------------------------------------------------ репликация (лидер)
    def _is_target(self, peer):
        """Кому лидер реплицирует: члены, learner'ы и недавно удалённые (досылка записи об удалении)."""
        if peer in self.members and peer != self.node_id:
            return True
        if peer in self.learners:
            return True
        d = self.draining.get(peer)
        return bool(d and time.time() < d["until"])

    def _ensure_replicator(self, peer):
        """Под self.lock, только лидер. Запускает поток репликации на peer, если его ещё нет."""
        ev = self.replicators.get(peer)
        if ev is not None:
            ev.set()
            return
        self.next_index[peer] = self.last_log_index() + 1
        self.match_index[peer] = 0
        ev = threading.Event()
        self.replicators[peer] = ev
        threading.Thread(target=self._replicator, args=(peer, self.term, ev), daemon=True).start()

    def _wake_all(self):
        for ev in list(self.replicators.values()):
            ev.set()

    def _replicator(self, peer, term, ev):
        while True:
            with self.lock:
                if self.role != "leader" or self.term != term or not self._is_target(peer):
                    if self.replicators.get(peer) is ev:
                        del self.replicators[peer]
                    return
            progressed = self._replicate_to(peer, term)
            if progressed:
                with self.lock:
                    more = self.next_index.get(peer, 1) <= self.last_log_index()
                if more:
                    continue
            ev.wait(HEARTBEAT_INTERVAL)
            ev.clear()

    def _replicate_to(self, peer, term):
        with self.lock:
            if self.role != "leader" or self.term != term:
                return False
            ni = self.next_index.get(peer, self.last_log_index() + 1)
            if ni <= self.snap_idx:
                msg = {"type": "INSTALL_SNAPSHOT", "term": term, "leader_id": self.node_id,
                       "last_included_index": self.snap_idx, "last_included_term": self.snap_term,
                       "state": self.snap_data["state"], "last_req": self.snap_data["last_req"],
                       "members": self.snap_data["members"]}
                installing = True
            else:
                installing = False
                prev_idx = ni - 1
                prev_term = self.term_at(prev_idx)
                entries = self.log[ni - self.snap_idx - 1: ni - self.snap_idx - 1 + MAX_BATCH]
                msg = {"type": "APPEND_ENTRIES", "term": term, "leader_id": self.node_id,
                       "prev_log_index": prev_idx, "prev_log_term": prev_term,
                       "entries": entries, "leader_commit": self.commit_index}
        if installing:
            self.log_msg(f"узлу {peer} нужен префикс <= {msg['last_included_index']} (next_index={ni}): "
                         f"отправляю INSTALL_SNAPSHOT")
        r = self.send(peer, msg)
        if not r:
            return False
        with self.lock:
            self.last_ack[peer] = time.time()
            if r.get("term", 0) > self.term:
                self.log_msg(f"узел {peer} в term {r['term']} - я устарел")
                self._step_down(r["term"])
                return False
            if self.role != "leader" or self.term != term:
                return False
            if r.get("success"):
                self.match_index[peer] = max(self.match_index.get(peer, 0), r["match_index"])
                self.next_index[peer] = self.match_index[peer] + 1
                self._advance_commit()
            elif not installing:
                hint = r.get("last_log_index", ni - 2)
                self.next_index[peer] = max(1, min(ni - 1, hint + 1))
                self.log_msg(f"узел {peer}: лог не совпал на prev={prev_idx}, "
                             f"next_index -> {self.next_index[peer]}")
        return True

    def _advance_commit(self):
        """Под self.lock. N коммитится, если он у majority ЧЛЕНОВ текущей конфигурации
        (match_index посторонних - learner'ов, удалённых - не считается) и из текущего term."""
        if self.role == "leader":
            for n in range(self.last_log_index(), self.commit_index, -1):
                if self.term_at(n) != self.term:
                    break
                count = (1 if self.node_id in self.members else 0) + \
                        sum(1 for p in self.peers if self.match_index.get(p, 0) >= n)
                if count >= self.majority:
                    self.commit_index = n
                    self._save_commit()
                    self.log_msg(f"COMMIT idx={n} ({count}/{len(self.members)} членов, "
                                 f"нужно {self.majority})")
                    break
        self._after_apply()

    # ------------------------------------------------------------ изменение конфигурации (лидер)
    def _leader_config_changed(self, old, new, idx):
        """Под self.lock. Лидер применил CHANGE_CONFIG: подстроить репликацию."""
        for p in new:
            if p != self.node_id:
                self.learners.pop(p, None)
                self._ensure_replicator(p)
        for p in old:
            if p not in new and p != self.node_id:
                self.draining[p] = {"until": time.time() + DRAIN_SECONDS, "index": idx}
                self.log_msg(f"узел {p} удалён из конфигурации: ещё {DRAIN_SECONDS:g} с досылаю ему лог")
                self._ensure_replicator(p)
        if self.node_id not in new:
            self.retiring = True
            self.log_msg("меня удалили из конфигурации: дожимаю commit до оставшихся и ухожу с лидерства")
            threading.Thread(target=self._retire, args=(idx,), daemon=True).start()

    def _retire(self, idx):
        """Лидер удалил сам себя: убедиться, что оставшиеся узнали о commit, затем сложить полномочия."""
        t_end = time.time() + 4.0
        while time.time() < t_end:
            with self.lock:
                if self.role != "leader":
                    return
                self._wake_all()
                if all(self.match_index.get(p, 0) >= idx for p in self.peers):
                    break
            time.sleep(0.1)
        time.sleep(HEARTBEAT_INTERVAL * 2.2)             # ещё минимум один AppendEntries с leader_commit >= idx
        with self.lock:
            self.role = "follower"
            self.leader_id = None
            self.removed = True
            self.cond.notify_all()
        self.log_msg("лидерство сложено (я удалён из кластера)")
        self._on_self_removed(already_logged=True)

    def _on_self_removed(self, already_logged=False):
        self.removed = True
        if not already_logged:
            self.log_msg("меня НЕТ в новой конфигурации - я удалён из кластера")
        if self.exit_on_remove:
            self.log_msg("политика: завершаю процесс через 0.5 с (exit_on_remove)")

            def _exit():
                logging.info("[node %d] процесс завершён после удаления из кластера", self.node_id)
                os._exit(0)

            t = threading.Timer(0.5, _exit)
            t.daemon = True
            t.start()

    def _pending_config(self):
        """Незакоммиченная CHANGE_CONFIG в логе (или None)."""
        for e in reversed(self.log):
            if e["index"] <= self.commit_index:
                break
            if e["command"]["op"] == "CHANGE_CONFIG":
                return e
        return None

    def _alive(self, peer):
        return time.time() - self.last_ack.get(peer, 0) < ALIVE_WINDOW

    def _learner_lag(self, nid):
        """lag learner'а в записях или None, если не learner / не отвечает."""
        if nid not in self.learners or not self._alive(nid):
            return None
        return self.last_log_index() - self.match_index.get(nid, 0)

    def _safe_after(self, new_members):
        """Живых членов новой конфигурации (по свежим ответам) должно хватать на её кворум."""
        need = len(new_members) // 2 + 1
        alive = (1 if self.node_id in new_members else 0) + \
                sum(1 for p in new_members if p != self.node_id and self._alive(p))
        return alive >= need, alive, need

    def handle_members(self, msg):
        with self.lock:
            if self.role != "leader" or self.retiring:
                return self._not_leader()
            return {"type": "MEMBERS_OK", "members": dict(self.members), "majority": self.majority,
                    "config_index": self.config_index, "leader": self.node_id, "term": self.term,
                    "learners": dict(self.learners), "commit_index": self.commit_index,
                    "last_log_index": self.last_log_index()}

    def handle_add_learner(self, msg):
        try:
            nid, addr = int(msg["id"]), str(msg["addr"])
            parse_addr(addr)
        except (KeyError, TypeError, ValueError):
            return {"type": "ERROR", "error": "bad_request", "message": "нужны id и addr=host:port"}
        with self.lock:
            if self.role != "leader" or self.retiring:
                return self._not_leader()
            if nid in self.members:
                if self.members[nid] != addr:
                    return {"type": "ERROR", "error": "addr_mismatch",
                            "message": f"узел {nid} уже член с адресом {self.members[nid]}"}
                return {"type": "LEARNER_OK", "id": nid, "already_member": True, "lag": 0,
                        "reachable": True, "match_index": self.match_index.get(nid, 0),
                        "last_log_index": self.last_log_index()}
            if nid not in self.learners:
                self.log_msg(f"узел {nid} ({addr}) зарегистрирован как LEARNER: реплицирую ему лог, "
                             f"в кворум он не входит")
            self.learners[nid] = addr
            self.addr_book[nid] = parse_addr(addr)
            self._ensure_replicator(nid)
            lag = self._learner_lag(nid)
            return {"type": "LEARNER_OK", "id": nid, "already_member": False,
                    "reachable": self._alive(nid), "lag": lag,
                    "match_index": self.match_index.get(nid, 0),
                    "last_log_index": self.last_log_index()}

    def handle_change_config(self, msg):
        try:
            new = {int(m["id"]): str(m["addr"]) for m in msg["members"]}
            for a in new.values():
                parse_addr(a)
        except (KeyError, TypeError, ValueError):
            return {"type": "ERROR", "error": "bad_request", "message": "members: [{id, addr}, ...]"}
        force = bool(msg.get("force"))
        with self.lock:
            if self.role != "leader" or self.retiring:
                return self._not_leader()
            term = self.term
            if not new:
                return {"type": "ERROR", "error": "empty_config",
                        "message": "нельзя оставить кластер без членов"}
            if new == self.members:
                return {"type": "CONFIG_OK", "already": True, "index": self.config_index,
                        "members": dict(self.members), "majority": self.majority}
            pend = self._pending_config()
            if pend is not None:
                pm = {m["id"]: m["addr"] for m in pend["command"]["members"]}
                if pm != new:
                    return {"type": "ERROR", "error": "config_change_in_progress",
                            "message": f"предыдущая смена конфигурации (idx={pend['index']}) ещё не закоммичена"}
                idx = pend["index"]                       # тот же запрос повторили - просто ждём
            else:
                if self.commit_index < self.noop_index:
                    return {"type": "ERROR", "error": "leader_not_ready",
                            "message": "лидер ещё не закоммитил запись своего term"}
                added = set(new) - set(self.members)
                removed = set(self.members) - set(new)
                moved = [i for i in set(new) & set(self.members) if new[i] != self.members[i]]
                if moved or len(added) + len(removed) != 1:
                    return {"type": "ERROR", "error": "one_at_a_time",
                            "message": "за одну смену конфигурации можно добавить или удалить ровно один узел "
                                       "(иначе большинства старой и новой конфигураций могут не пересекаться)"}
                if added:
                    nid = next(iter(added))
                    lag = self._learner_lag(nid)
                    if not force and lag is None:
                        return {"type": "ERROR", "error": "not_a_learner",
                                "message": f"узел {nid} не отвечает или не зарегистрирован как learner "
                                           f"(сначала ADD_LEARNER и дождитесь догона)"}
                    if not force and lag > LEARNER_MAX_LAG:
                        return {"type": "ERROR", "error": "not_caught_up", "lag": lag,
                                "message": f"узел {nid} отстаёт на {lag} записей (допустимо {LEARNER_MAX_LAG})"}
                else:
                    ok, alive, need = self._safe_after(new)
                    if not force and not ok:
                        return {"type": "ERROR", "error": "unsafe_remove", "alive": alive, "need": need,
                                "message": f"после удаления живых членов {alive}, а кворум новой "
                                           f"конфигурации {need}: кластер потеряет доступность "
                                           f"(повторите с force, если это осознанно)"}
                entry = self.append_command({"op": "CHANGE_CONFIG", "members": members_to_list(new)})
                idx = entry["index"]
                self.log_msg(f"CHANGE_CONFIG записан в лог idx={idx}: {sorted(self.members)} -> "
                             f"{sorted(new)}; применится после commit (кворум пока старый: {self.majority})")
            self._wake_all()
            self._advance_commit()
            deadline = time.time() + PUT_TIMEOUT
            while True:
                if self.config_index >= idx and self.last_applied >= idx:
                    return {"type": "CONFIG_OK", "already": False, "index": idx,
                            "members": dict(self.members), "majority": self.majority}
                if self.role != "leader" or self.term != term:
                    return {"type": "ERROR", "error": "leader_changed", "leader": self.leader_id,
                            "message": "лидерство потеряно, исход неизвестен: проверьте MEMBERS и повторите"}
                remaining = deadline - time.time()
                if remaining <= 0:
                    return {"type": "ERROR", "error": "timeout", "leader": self.node_id,
                            "message": "CHANGE_CONFIG не закоммичен вовремя (нет кворума?)"}
                self.cond.wait(remaining)

    # ------------------------------------------------------------ репликация (follower)
    def on_append_entries(self, msg):
        with self.lock:
            def reply(success, match=0, hint=None):
                return {"type": "APPEND_ENTRIES_REPLY", "term": self.term, "from_id": self.node_id,
                        "success": success, "match_index": match,
                        "last_log_index": self.last_log_index() if hint is None else hint}

            if msg["term"] < self.term:
                return reply(False)
            if msg["term"] > self.term:
                self.term = msg["term"]
                self.voted_for = None
                self._save_meta()
            if self.role != "follower":
                self.log_msg(f"признаю лидера {msg['leader_id']}, становлюсь follower")
                self.cond.notify_all()
            self.role = "follower"
            self.leader_id = msg["leader_id"]
            self.last_heartbeat = time.time()

            prev_idx, prev_term = msg["prev_log_index"], msg["prev_log_term"]
            if prev_idx > self.last_log_index():
                return reply(False, hint=self.last_log_index())
            if prev_idx >= self.snap_idx:
                have = self.term_at(prev_idx)
                if have != prev_term:
                    i = prev_idx
                    while i > self.snap_idx + 1 and self.term_at(i - 1) == have:
                        i -= 1
                    self.log_msg(f"конфликт на prev_idx={prev_idx} (term {have} != {prev_term})")
                    return reply(False, hint=i - 1)

            new, truncated = [], False
            for k, e in enumerate(msg["entries"]):
                idx = prev_idx + 1 + k
                if idx <= self.snap_idx:
                    continue
                if idx <= self.last_log_index():
                    if self.term_at(idx) == e["term"]:
                        continue
                    if idx <= self.commit_index:
                        self.log_msg(f"ОШИБКА: конфликт в закоммиченной записи idx={idx}, отказ")
                        return reply(False)
                    self.log_msg(f"обрезаю хвост лога начиная с idx={idx} (конфликт term)")
                    del self.log[idx - self.snap_idx - 1:]
                    self.storage.truncate_from(idx)
                    truncated = True
                self.log.append(e)
                new.append(e)
            if new:
                self.storage.append_entries(new)
                self.log_msg(f"принял записи idx {new[0]['index']}..{new[-1]['index']} (на диске)")
            if truncated:
                self._rebuild_req_map()
            else:
                for e in new:
                    c = e["command"]
                    if c.get("client_id") is not None:
                        self.req_map[(c["client_id"], c["req_id"])] = e["index"]

            match = prev_idx + len(msg["entries"])
            if msg["leader_commit"] > self.commit_index:
                self.commit_index = max(self.commit_index, min(msg["leader_commit"], match))
                self._save_commit()
                self._after_apply()
            return reply(True, match)

    # ------------------------------------------------------------ клиентские операции
    def _not_leader(self):
        lid = self.leader_id
        return {"type": "ERROR", "error": "not_leader", "leader": lid,
                "leader_addr": self.members.get(lid) if lid is not None else None,
                "message": f"I am not leader, current leader is {lid}"}

    def _put_ok(self, sess, duplicate):
        return {"type": "PUT_OK", "key": sess["key"], "index": sess["index"],
                "term": sess["term"], "duplicate": duplicate}

    def handle_put(self, msg):
        key, cid, rid = msg.get("key"), msg.get("client_id"), msg.get("req_id")
        if key is None or cid is None or not isinstance(rid, int):
            return {"type": "ERROR", "error": "bad_request",
                    "message": "нужны key, client_id и целочисленный req_id"}
        with self.lock:
            if self.role != "leader" or self.retiring:
                return self._not_leader()
            term = self.term

            sess = self.last_req.get(cid)
            if sess and rid == sess["req_id"]:
                self.log_msg(f"PUT ({cid}, {rid}): повтор, уже применён на idx={sess['index']} "
                             f"- возвращаю прежний результат")
                return self._put_ok(sess, True)
            if sess and rid < sess["req_id"]:
                return {"type": "ERROR", "error": "stale_request",
                        "message": f"req_id {rid} старше последнего обработанного {sess['req_id']}"}

            idx = self.req_map.get((cid, rid))
            if idx is None:
                entry = self.append_command({"op": "PUT", "key": key, "value": msg.get("value"),
                                             "client_id": cid, "req_id": rid})
                idx = entry["index"]
                self.log_msg(f"PUT {key}={msg.get('value')!r} ({cid}, {rid}): "
                             f"записано в лог idx={idx} (fsync), жду commit")
            else:
                self.log_msg(f"PUT ({cid}, {rid}): уже в логе idx={idx}, "
                             f"новую запись НЕ добавляю, жду commit")
            if self.crash_point == "before_replicate":
                self.log_msg("CRASH POINT before_replicate: убиваю процесс")
                os._exit(1)
            self._wake_all()
            self._advance_commit()

            deadline = time.time() + PUT_TIMEOUT
            while True:
                if self.role != "leader" or self.term != term:
                    return {"type": "ERROR", "error": "leader_changed", "leader": self.leader_id,
                            "message": "leadership lost; outcome unknown, retry with same req_id"}
                if self.commit_index >= idx and self.last_applied >= idx:
                    sess = self.last_req.get(cid)
                    if sess and sess["req_id"] == rid:
                        if self.crash_point == "after_commit":
                            self.log_msg("CRASH POINT after_commit: убиваю процесс до ответа клиенту")
                            os._exit(1)
                        self.log_msg(f"PUT ({cid}, {rid}) подтверждён: idx={sess['index']}")
                        return self._put_ok(sess, False)
                    return {"type": "ERROR", "error": "leader_changed",
                            "message": "entry was overwritten, retry"}
                remaining = deadline - time.time()
                if remaining <= 0:
                    return {"type": "ERROR", "error": "timeout", "leader": self.node_id,
                            "message": "no commit within timeout (no quorum?)"}
                self.cond.wait(remaining)

    def _confirm_leadership(self, term):
        msg = {"type": "APPEND_ENTRIES", "term": term, "leader_id": self.node_id,
               "prev_log_index": 0, "prev_log_term": 0, "entries": [], "leader_commit": 0}
        with self.lock:
            need = self.majority
            me = 1 if self.node_id in self.members else 0
        replies = self.broadcast(msg)                     # только члены
        ok = me
        for r in replies.values():
            if not r:
                continue
            if r.get("term", 0) > term:
                self._step_down(r["term"])
                return False
            if r.get("term") == term:
                ok += 1
        return ok >= need

    def on_get(self, msg):
        with self.lock:
            if self.role != "leader" or self.retiring:
                return self._not_leader()
            term = self.term
            deadline = time.time() + PUT_TIMEOUT
            while self.commit_index < self.noop_index:
                remaining = deadline - time.time()
                if remaining <= 0 or self.role != "leader":
                    return {"type": "ERROR", "error": "not_ready", "leader": self.node_id}
                self.cond.wait(remaining)
        if not self._confirm_leadership(term):
            with self.lock:
                return self._not_leader()
        with self.lock:
            if self.role != "leader" or self.term != term or self.retiring:
                return self._not_leader()
            key = msg["key"]
            return {"type": "GET_OK", "key": key, "found": key in self.state,
                    "value": self.state.get(key), "commit_index": self.commit_index}

    def on_dump(self, msg):
        with self.lock:
            out = {"type": "DUMP_OK", "node_id": self.node_id, "state": self.role,
                   "term": self.term, "voted_for": self.voted_for, "leader": self.leader_id,
                   "members": dict(self.members), "majority": self.majority if self.members else None,
                   "config_index": self.config_index, "is_member": self.node_id in self.members,
                   "learners": sorted(self.learners), "removed": self.removed,
                   "log_len": len(self.log), "last_log_index": self.last_log_index(),
                   "snap_idx": self.snap_idx, "snap_term": self.snap_term,
                   "commit_index": self.commit_index, "last_applied": self.last_applied,
                   "data": dict(self.state),
                   "last_req": {c: s["req_id"] for c, s in self.last_req.items()},
                   "snapshots_taken": self.snapshots_taken,
                   "snapshots_installed": self.snapshots_installed,
                   "recovery_ms": self.recovery_ms, "ready_ms": self.ready_ms,
                   "storage": dict(self.storage.stats), "data_dir": self.node_dir}
            if msg.get("full"):
                out["log"] = [{"index": e["index"], "term": e["term"], "op": e["command"]["op"],
                               "key": e["command"].get("key"),
                               "client_id": e["command"].get("client_id"),
                               "req_id": e["command"].get("req_id")} for e in self.log]
            return out

    def on_crash_point(self, msg):
        self.crash_point = msg.get("point") or None
        self.log_msg(f"crash_point = {self.crash_point}")
        return {"type": "OK", "crash_point": self.crash_point}

    # ------------------------------------------------------------ фоновые циклы и запуск
    def election_timeout_loop(self):
        while True:
            time.sleep(0.1)
            with self.lock:
                if self.role == "leader":
                    continue
                if self.node_id not in self.members:       # non-member никогда не начинает выборы
                    self.last_heartbeat = time.time()
                    continue
                expired = time.time() - self.last_heartbeat > self.election_timeout
                if expired:
                    self.election_timeout = random.uniform(*ELECTION_TIMEOUT)
                    self.last_heartbeat = time.time()
            if expired:
                self.log_msg("heartbeat потерян - выборы")
                self.start_election()

    def handle_message(self, msg):
        handlers = {
            "REQUEST_VOTE": self.on_request_vote,
            "APPEND_ENTRIES": self.on_append_entries,
            "INSTALL_SNAPSHOT": self.on_install_snapshot,
            "PUT": self.handle_put,
            "GET": self.on_get,
            "MEMBERS": self.handle_members,
            "ADD_LEARNER": self.handle_add_learner,
            "CHANGE_CONFIG": self.handle_change_config,
            "DUMP": self.on_dump,
            "CRASH_POINT": self.on_crash_point,
        }
        handler = handlers.get(msg.get("type"))
        if handler is None:
            return {"type": "ERROR", "error": "unknown_type"}
        return handler(msg)

    def _handle_conn(self, conn, addr):
        with conn:
            conn.settimeout(PUT_TIMEOUT + 5)
            try:
                line = conn.makefile("r", encoding="utf-8").readline()
                if not line:
                    return
                reply = self.handle_message(json.loads(line))
            except Exception as e:  # noqa: BLE001
                reply = {"type": "ERROR", "error": f"bad_request: {e}"}
            try:
                conn.sendall((json.dumps(reply) + "\n").encode("utf-8"))
            except OSError:
                pass

    def serve(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("0.0.0.0", self.port))
        srv.listen(64)
        self.ready_ms = round((time.time() - T0) * 1000, 1)
        self.log_msg(f"ГОТОВ принимать запросы на {self.listen_addr}: {self.ready_ms} мс от старта "
                     f"(recovery {self.recovery_ms} мс); members={sorted(self.members)}")
        while True:
            conn, addr = srv.accept()
            threading.Thread(target=self._handle_conn, args=(conn, addr), daemon=True).start()

    def start(self):
        threading.Thread(target=self.serve, daemon=True).start()
        threading.Thread(target=self.election_timeout_loop, daemon=True).start()
        threading.Thread(target=self.metrics_loop, daemon=True).start()
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            self.log_msg("остановлен (Ctrl+C)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Lab 7: узел кластера (Raft + snapshots + изменение членства)")
    ap.add_argument("node_id", type=int)
    ap.add_argument("--addr", default=None, help="адрес этого узла host:port "
                    "(по умолчанию: из members, иначе 127.0.0.1:900<id>)")
    ap.add_argument("--initial-members", default=None,
                    help=f"id=addr,... ТОЛЬКО для первого запуска на пустом диске "
                         f"(по умолчанию для узлов 1-3: {DEFAULT_INITIAL})")
    ap.add_argument("--joining", action="store_true",
                    help="новый узел для добавления в работающий кластер: не входит в кворум, "
                         "не баллотируется, догоняет лог как learner")
    ap.add_argument("--peers", default=DEFAULT_INITIAL,
                    help="контакты id=addr,... (кого набирать; НЕ определяют кворум)")
    ap.add_argument("--no-exit-on-remove", action="store_true",
                    help="после удаления из кластера не завершать процесс, а остаться non-member")
    ap.add_argument("--data-dir", default=DEFAULT_DATA_ROOT, help="корень; каталог узла = <root>/node<id>")
    ap.add_argument("--data", default=None, help="явный каталог узла (приоритетнее --data-dir)")
    ap.add_argument("--snapshot-threshold", type=int, default=SNAPSHOT_THRESHOLD)
    ap.add_argument("--metrics-interval", type=float, default=METRICS_INTERVAL_SEC)
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    initial = parse_members(args.initial_members) if args.initial_members else \
        (parse_members(DEFAULT_INITIAL) if args.node_id in (1, 2, 3) else None)
    node_dir = os.path.normpath(args.data or os.path.join(args.data_dir, f"node{args.node_id}"))
    try:
        node = Node(args.node_id, node_dir, initial_members=initial,
                    contacts=parse_members(args.peers) if args.peers else None,
                    joining=args.joining, snapshot_threshold=args.snapshot_threshold,
                    metrics_interval=args.metrics_interval,
                    exit_on_remove=not args.no_exit_on_remove, listen_addr=args.addr)
    except ValueError as e:
        raise SystemExit(f"ОШИБКА: {e}")
    node.start()
