#!/usr/bin/env python3
"""
Проверки логики членства БЕЗ сети (шаг 7 "практических советов": начинать с CHANGE_CONFIG вручную
на стабильном кластере, без настоящего 4-го процесса):   python test_membership_local.py

Узлы создаются как объекты Node; сообщения лидера подаются прямо в on_append_entries и т.д.
Проверяется: bootstrap, конфигурация из лога (а не из CLI), apply CHANGE_CONFIG, пересчёт majority,
учёт только членов при commit и выборах, политика non-member, защита remove, members в snapshot'е.
"""
import logging
import tempfile
import time

import node as nd
from node import Node, members_to_list

logging.disable(logging.CRITICAL)

M3 = {1: "127.0.0.1:19001", 2: "127.0.0.1:19002", 3: "127.0.0.1:19003"}
A4 = "127.0.0.1:19004"


def mk(node_id=2, members=None, **kw):
    kw.setdefault("exit_on_remove", False)
    kw.setdefault("metrics_interval", 3600)
    kw.setdefault("snapshot_threshold", 10 ** 9)
    return Node(node_id, kw.pop("dir", None) or tempfile.mkdtemp(), initial_members=members or M3, **kw)


def cfg_entry(index, term, members, bootstrap=False):
    cmd = {"op": "CHANGE_CONFIG", "members": members_to_list(members)}
    if bootstrap:
        cmd["bootstrap"] = True
    return {"term": term, "index": index, "command": cmd}


def ae(n, term, entries, prev_idx, prev_term, commit, leader=1):
    return n.on_append_entries({"term": term, "leader_id": leader, "prev_log_index": prev_idx,
                                "prev_log_term": prev_term, "entries": entries, "leader_commit": commit})


# ------------------------------------------------------------------ bootstrap и источник истины
def test_bootstrap_writes_config_as_first_log_entry():
    n = mk(2)
    assert n.log[0]["index"] == 1 and n.log[0]["term"] == 0
    assert n.log[0]["command"]["op"] == "CHANGE_CONFIG" and n.log[0]["command"]["bootstrap"]
    assert n.members == M3 and n.majority == 2 and n.commit_index == 1 == n.last_applied


def test_bootstrap_entry_is_identical_on_all_nodes():
    entries = [mk(i).log[0] for i in (1, 2, 3)]
    assert entries[0] == entries[1] == entries[2], "bootstrap-запись должна быть детерминированной"


def test_restart_takes_members_from_log_not_cli():
    d = tempfile.mkdtemp()
    n = mk(2, dir=d)
    n.storage.close()
    # перезапуск с "неправильным" CLI-списком: он обязан быть проигнорирован
    n2 = Node(2, d, initial_members={2: "127.0.0.1:19002", 9: "127.0.0.1:19009"}, exit_on_remove=False,
              metrics_interval=3600)
    assert n2.members == M3, n2.members
    assert not n2.bootstrapped and len(n2.log) == 1
    n2.storage.close()


def test_fresh_node_without_members_or_joining_is_error():
    try:
        Node(5, tempfile.mkdtemp(), initial_members=None, exit_on_remove=False)
    except ValueError as e:
        assert "--joining" in str(e)
        return
    raise AssertionError("ожидали ValueError")


def test_node_not_in_initial_members_is_error():
    try:
        Node(4, tempfile.mkdtemp(), initial_members=M3, exit_on_remove=False)
    except ValueError:
        return
    raise AssertionError("узла 4 нет в initial-members -> нужна ошибка")


def test_joiner_starts_without_members_and_does_not_campaign():
    n = Node(4, tempfile.mkdtemp(), initial_members=None, joining=True, exit_on_remove=False,
             contacts=M3, metrics_interval=3600)
    assert n.members == {} and n.majority == nd.INF and n.log == []
    t = n.term
    n.start_election()
    assert n.term == t and n.role == "follower", "non-member не должен баллотироваться"


# ------------------------------------------------------------------ apply CHANGE_CONFIG и кворум
def test_apply_change_config_updates_members_and_majority():
    n = mk(2)
    new = dict(M3)
    new[4] = A4
    r = ae(n, 1, [cfg_entry(2, 1, new)], 1, 0, commit=1)       # записан, но НЕ закоммичен
    assert r["success"]
    assert n.members == M3 and n.majority == 2, "до commit конфигурация не должна меняться"
    r = ae(n, 1, [], 2, 1, commit=2)                            # leader_commit дошёл -> apply
    assert r["success"] and n.members == new and n.majority == 3 and n.config_index == 2
    assert n.addr_book[4] == ("127.0.0.1", 19004)


def test_majority_for_sizes():
    for size, maj in ((1, 1), (2, 2), (3, 2), (4, 3), (5, 3)):
        members = {i: f"127.0.0.1:{19000 + i}" for i in range(1, size + 1)}
        n = Node(1, tempfile.mkdtemp(), initial_members=members, exit_on_remove=False, metrics_interval=3600)
        assert n.majority == maj, (size, n.majority)


def make_leader(members=None):
    """Узел 1 в роли лидера term=1 (без сети: peer'ы недоступны, match_index задаём руками)."""
    n = mk(1, members=members)
    n.term = 1
    with n.lock:
        n.role = "leader"
        n._become_leader()
    return n


def test_commit_counts_only_members():
    n = make_leader()                                           # члены {1,2,3}, majority 2
    with n.lock:
        last = n.append_command({"op": "NOOP"})["index"]
        n.match_index[4] = last                                 # learner/посторонний - не считается
        n.match_index[9] = last
        n.commit_index = last - 1
        n._advance_commit()
        assert n.commit_index == last - 1, "match_index не-членов не должен давать commit"
        n.match_index[2] = last                                 # настоящий член -> 2 из 3
        n._advance_commit()
        assert n.commit_index == last


def test_commit_uses_new_majority_after_add():
    n = make_leader()
    new = dict(M3)
    new[4] = A4
    with n.lock:
        n.commit_index = n.last_log_index()                     # всё прежнее закоммичено
        n.last_applied = n.commit_index
        e = n.append_command({"op": "CHANGE_CONFIG", "members": members_to_list(new)})
        n.match_index[2] = e["index"]                           # 2 из 3 (старый кворум) -> commit
        n._advance_commit()
        assert n.commit_index == e["index"] and n.members == new and n.majority == 3
        last = n.append_command({"op": "NOOP"})["index"]
        n.match_index[2] = last                                 # теперь 2 из 4 - НЕ кворум
        n._advance_commit()
        assert n.commit_index == last - 1, "после add нужно 3 из 4"
        n.match_index[3] = last                                 # 3 из 4
        n._advance_commit()
        assert n.commit_index == last


def test_vote_from_non_member_is_ignored_and_term_not_bumped():
    n = mk(2)
    t = n.term
    r = n.on_request_vote({"term": t + 5, "candidate_id": 9, "last_log_term": 9, "last_log_index": 99})
    assert r["granted"] is False and n.term == t, "удалённый/чужой узел не должен повышать term кластера"
    r = n.on_request_vote({"term": t + 1, "candidate_id": 3, "last_log_term": 0, "last_log_index": 1})
    assert r["granted"] is True and n.term == t + 1


def test_election_needs_majority_of_current_members_only():
    """Кандидат в конфигурации из 3 членов выигрывает с 2 голосами, а не с 1."""
    n = mk(1)
    sent = []
    n.broadcast = lambda msg, targets=None: (sent.append(sorted(n.peers)) or
                                             {2: {"term": n.term, "granted": True}, 3: None})
    n.start_election()
    assert n.role == "leader" and sent[0] == [2, 3]
    n2 = mk(1)
    n2.broadcast = lambda msg, targets=None: {2: None, 3: None}
    n2.start_election()
    assert n2.role == "follower", "одного своего голоса из 3 недостаточно"


# ------------------------------------------------------------------ remove и non-member
def test_follower_removed_from_config_becomes_non_member():
    n = mk(2)
    new = {1: M3[1], 3: M3[3]}
    ae(n, 1, [cfg_entry(2, 1, new)], 1, 0, commit=2)
    assert n.members == new and n.majority == 2 and n.removed is True
    t = n.term
    n.start_election()
    assert n.term == t, "удалённый узел не должен начинать выборы"
    # но записи лидера он по-прежнему принимает (чтобы узнать о собственном удалении)
    assert ae(n, 1, [], 2, 1, commit=2)["success"]


def test_remove_triggers_exit_policy():
    n = mk(2, exit_on_remove=True)
    fired = []
    n._on_self_removed = lambda already_logged=False: fired.append(1)
    ae(n, 1, [cfg_entry(2, 1, {1: M3[1], 3: M3[3]})], 1, 0, commit=2)
    assert fired == [1]


def test_change_config_validations_on_leader():
    n = make_leader()
    with n.lock:
        n.commit_index = n.last_log_index()
        n.last_applied = n.commit_index
        n.noop_index = 0

    def cc(members, **kw):
        return n.handle_change_config({"type": "CHANGE_CONFIG", "members": members_to_list(members), **kw})

    assert cc({})["error"] == "empty_config"
    assert cc(M3)["already"] is True                                           # идемпотентность
    two = dict(M3)
    two[4], two[5] = A4, "127.0.0.1:19005"
    assert cc(two)["error"] == "one_at_a_time"
    assert cc({1: M3[1]})["error"] == "one_at_a_time"                          # убрать сразу двух
    one = dict(M3)
    one[4] = A4
    assert cc(one)["error"] == "not_a_learner", "add без learner'а должен быть отклонён"
    moved = dict(M3)
    moved[2] = "127.0.0.1:1"
    assert cc(moved)["error"] == "one_at_a_time", "смена адреса существующего члена - не add/remove"


def test_unsafe_remove_is_refused_and_force_overrides():
    n = make_leader()
    with n.lock:
        n.commit_index = n.last_log_index()
        n.last_applied = n.commit_index
        n.last_ack[2] = time.time()                                            # 2 жив, 3 - нет
    new = {1: M3[1], 3: M3[3]}                                                 # убираем живого 2: останутся 1 (жив) и 3 (мёртв)
    r = n.handle_change_config({"type": "CHANGE_CONFIG", "members": members_to_list(new)})
    assert r["error"] == "unsafe_remove" and r["alive"] == 1 and r["need"] == 2, r
    new = {1: M3[1], 2: M3[2]}                                                 # убираем МЁРТВОГО 3: останутся 1 и 2, оба живы
    ok, alive, need = n._safe_after(new)
    assert ok and alive == 2 and need == 2


def test_not_leader_cannot_change_config():
    n = mk(2)
    r = n.handle_change_config({"type": "CHANGE_CONFIG", "members": members_to_list({1: M3[1], 2: M3[2]})})
    assert r["error"] == "not_leader"


# ------------------------------------------------------------------ members в snapshot'е
def test_snapshot_contains_members_and_restores_them():
    d = tempfile.mkdtemp()
    n = mk(2, dir=d, snapshot_threshold=4)
    new = dict(M3)
    new[4] = A4
    entries = [cfg_entry(2, 1, new)] + [
        {"term": 1, "index": i, "command": {"op": "PUT", "key": f"k{i}", "value": i,
                                            "client_id": "c", "req_id": i}} for i in range(3, 11)]
    r = ae(n, 1, entries, 1, 0, commit=10)
    assert r["success"] and n.snapshots_taken >= 1 and n.snap_idx > 2
    assert n.snap_data["members"] == new, "snapshot должен нести members"
    assert all(e["command"]["op"] != "CHANGE_CONFIG" for e in n.log), "CHANGE_CONFIG уже внутри snapshot'а"
    n.storage.close()
    # рестарт: members - только из snapshot'а + хвоста, CLI с другим списком игнорируется
    n2 = Node(2, d, initial_members={2: M3[2]}, exit_on_remove=False, metrics_interval=3600)
    assert n2.members == new and n2.majority == 3 and n2.state["k10"] == 10
    n2.storage.close()


def test_install_snapshot_brings_members_to_joiner():
    j = Node(4, tempfile.mkdtemp(), initial_members=None, joining=True, exit_on_remove=False,
             contacts=M3, metrics_interval=3600)
    new = dict(M3)
    new[4] = A4
    r = j.on_install_snapshot({"term": 2, "leader_id": 1, "last_included_index": 40, "last_included_term": 2,
                               "state": {"a": 1}, "last_req": {}, "members": {str(k): v for k, v in new.items()}})
    assert r["success"] and j.members == new and j.majority == 3 and j.state == {"a": 1}
    assert 4 in j.members, "после snapshot'а узел видит себя в members и может баллотироваться"


def test_learner_receives_log_but_is_not_member():
    """Узел-joiner принимает записи лидера (догон) и узнаёт конфигурацию из лога."""
    j = Node(4, tempfile.mkdtemp(), initial_members=None, joining=True, exit_on_remove=False,
             contacts=M3, metrics_interval=3600)
    boot = cfg_entry(1, 0, M3, bootstrap=True)
    put = {"term": 1, "index": 2, "command": {"op": "PUT", "key": "x", "value": 7, "client_id": "c", "req_id": 1}}
    assert ae(j, 1, [boot, put], 0, 0, commit=2)["success"]
    assert j.state == {"x": 7} and j.members == M3 and 4 not in j.members
    t = j.term
    j.start_election()
    assert j.term == t, "пока узла нет в members, он не баллотируется"
    new = dict(M3)
    new[4] = A4
    assert ae(j, 1, [cfg_entry(3, 1, new)], 2, 1, commit=3)["success"]
    assert j.members == new and 4 in j.members and j.removed is False


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"OK  {t.__name__}")
    print(f"\nВсе {len(tests)} локальных тестов членства пройдены")
