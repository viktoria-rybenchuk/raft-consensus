from raft.core.log import Log
from raft.core.messages import LogEntry


def entries(*terms):
    return [LogEntry(term=t, command=f"cmd{t}") for t in terms]


def test_empty_log_properties():
    log = Log()
    assert log.last_index == 0
    assert log.last_term == 0
    assert list(log) == []
    assert log.entries_from(1) == ()


def test_append_updates_last_index_and_last_term():
    log = Log()
    log.append(*entries(1, 1, 2))
    assert log.last_index == 3
    assert log.last_term == 2
    assert list(log) == entries(1, 1, 2)


def test_entry_at_returns_correct_entry():
    log = Log()
    e = entries(1, 2, 2)
    log.append(*e)
    assert log.entry_at(1) == e[0]
    assert log.entry_at(2) == e[1]
    assert log.entry_at(3) == e[2]


def test_term_at_index_zero_is_zero():
    log = Log()
    assert log.term_at(0) == 0
    log.append(*entries(1, 2))
    assert log.term_at(0) == 0


def test_term_at_valid_indices():
    log = Log()
    log.append(*entries(1, 1, 3))
    assert log.term_at(1) == 1
    assert log.term_at(2) == 1
    assert log.term_at(3) == 3


def test_truncate_from_middle():
    log = Log()
    log.append(*entries(1, 2, 3, 4))
    log.truncate_from(2)
    assert log.last_index == 1
    assert list(log) == entries(1)


def test_truncate_from_head_empties_log():
    log = Log()
    log.append(*entries(1, 2, 3))
    log.truncate_from(1)
    assert log.last_index == 0
    assert log.last_term == 0
    assert list(log) == []


def test_truncate_from_past_end_is_noop():
    log = Log()
    log.append(*entries(1, 2))
    log.truncate_from(5)
    assert log.last_index == 2
    assert list(log) == entries(1, 2)


def test_entries_from_suffix():
    log = Log()
    e = entries(1, 1, 2, 3)
    log.append(*e)
    assert log.entries_from(1) == tuple(e)
    assert log.entries_from(3) == tuple(e[2:])
    assert log.entries_from(4) == tuple(e[3:])


def test_entries_from_past_end_is_empty():
    log = Log()
    log.append(*entries(1, 2))
    assert log.entries_from(3) == ()
    assert log.entries_from(10) == ()


def test_iter_yields_entries_in_order():
    log = Log()
    e = entries(1, 2, 3)
    log.append(*e)
    assert [entry for entry in log] == e
