import ctypes
import itertools
import json
import struct
import sys
import tempfile
import time
from pathlib import Path

import fdb

VERSION, CLUSTER = int(sys.argv[1]), sys.argv[2]
fdb.api_version(VERSION)
db = fdb.open(CLUSTER)
capi = fdb.impl._capi
capi.fdb_transaction_get_total_cost.argtypes = [ctypes.c_void_p]
capi.fdb_transaction_get_total_cost.restype = ctypes.c_void_p
PROBES = []
LONG = b"k" * 10_050


def probe(run):
    PROBES.append(run)
    return run


def settle(future, limit=3.0):
    deadline = time.monotonic() + limit
    while not future.is_ready():
        if time.monotonic() > deadline:
            return "pending"
        time.sleep(0.001)
    value = future.wait()
    return getattr(value, "value", value)


def outcome(step):
    try:
        value = step()
        value = settle(value) if isinstance(value, fdb.impl.Future) else value
        value = value.to_list() if isinstance(value, fdb.impl.FDBRange) else value
        value = value.value if isinstance(value, fdb.impl.Value) else value
        if isinstance(value, list):
            return [(kv.key, kv.value) if hasattr(kv, "value") else bytes(kv) for kv in value]
        return value
    except fdb.FDBError as error:
        return f"E{error.code}"
    except Exception as error:
        return type(error).__name__


def fresh(*options):
    transaction = db.create_transaction()
    for option in options:
        getattr(transaction.options, option)()
    return transaction


def alone(step, *options):
    transaction = fresh(*options)
    return outcome(lambda: step(transaction))


def inside(tenant, step):
    transaction = tenant.create_transaction()
    return outcome(lambda: step(transaction))


def assign(transaction, key, value):
    return outcome(lambda: transaction.set(key, value))


def write(pairs):
    @fdb.transactional
    def run(tr):
        tr.clear_range(b"", b"\xff")
        for key, value in pairs.items():
            tr[key] = value

    run(db)


def option(transaction, code, value):
    return capi.fdb_transaction_set_option(
        transaction.tpointer, code, value, 0 if value is None else len(value)
    )


def raw(transaction, name, *arguments):
    return fdb.impl.FutureInt64(getattr(capi, name)(transaction.tpointer, *arguments))


def survey(transaction):
    return {
        "get": outcome(lambda: transaction.get(b"a")),
        "snapshot": outcome(lambda: transaction.snapshot.get(b"a")),
        "get_key": outcome(lambda: transaction.get_key(fdb.KeySelector.first_greater_than(b"a"))),
        "range": outcome(lambda: transaction.get_range(b"a", b"c", 5)),
        "version": type(outcome(lambda: transaction.get_read_version())).__name__,
        "size": type(outcome(lambda: transaction.get_approximate_size())).__name__,
        "estimate": type(outcome(lambda: transaction.get_estimated_range_size_bytes(b"a", b"b"))).__name__,
        "split": outcome(lambda: transaction.get_range_split_points(b"a", b"b", 1000)),
        "commit": outcome(lambda: transaction.commit()),
        "retry": outcome(lambda: transaction.on_error(1020)),
        "again": outcome(lambda: transaction.get(b"a")),
    }


def each_alone(prepare):
    return {name: survey_one(prepare(), name) for name in ONE}


ONE = {
    "get": lambda t: t.get(b"a"),
    "missing": lambda t: t.get(b"zz"),
    "range": lambda t: t.get_range(b"a", b"c", 5),
    "get_key": lambda t: t.get_key(fdb.KeySelector.first_greater_than(b"a")),
    "version": lambda t: isinstance(settle(t.get_read_version()), int),
    "size": lambda t: isinstance(settle(t.get_approximate_size()), int),
    "estimate": lambda t: isinstance(settle(t.get_estimated_range_size_bytes(b"a", b"b")), int),
    "split": lambda t: t.get_range_split_points(b"a", b"b", 1000),
    "commit": lambda t: t.commit(),
    "watch": lambda t: settle(t.watch(b"a"), 0.1),
    "stamp": lambda t: settle(t.get_versionstamp(), 0.1),
    "retry": lambda t: t.on_error(1020),
    "conflict": lambda t: t.add_read_conflict_range(b"a", b"b"),
    "committed": lambda t: t.get_committed_version() > 0,
}


def survey_one(transaction, name):
    first = outcome(lambda: ONE[name](transaction))
    return first, outcome(lambda: transaction.get(b"a"))


@probe
def after_commit():
    def prepare():
        transaction = fresh()
        transaction[b"a"] = b"2"
        transaction.commit().wait()
        return transaction

    return each_alone(prepare)


@probe
def after_read_only_commit():
    def prepare():
        transaction = fresh()
        transaction.get(b"a").wait()
        transaction.commit().wait()
        return transaction

    return each_alone(prepare)


def conflicted():
    loser = fresh()
    loser.get(b"a").wait()
    loser[b"b"] = b"9"
    winner = fresh()
    winner[b"a"] = b"1"
    winner.commit().wait()
    return outcome(lambda: loser.commit()), loser


@probe
def after_failed_commit():
    return conflicted()[0], each_alone(lambda: conflicted()[1])


@probe
def after_commit_unprotected():
    def prepare():
        transaction = fresh("set_used_during_commit_protection_disable")
        transaction[b"a"] = b"2"
        transaction.commit().wait()
        return transaction

    return each_alone(prepare)


@probe
def after_cancel():
    def prepare():
        transaction = fresh()
        transaction[b"a"] = b"2"
        transaction.cancel()
        return transaction

    return each_alone(prepare)


@probe
def after_value_too_large():
    def prepare():
        transaction = fresh()
        assign(transaction, b"a", b"v" * 100_001)
        return transaction

    return each_alone(prepare)


@probe
def after_value_too_large_and_cancel():
    def prepare():
        transaction = fresh()
        assign(transaction, b"a", b"v" * 100_001)
        transaction.cancel()
        return transaction

    return each_alone(prepare)


@probe
def after_fatal_retry():
    def prepare():
        transaction = fresh()
        transaction[b"a"] = b"2"
        outcome(lambda: transaction.on_error(2000))
        return transaction

    return each_alone(prepare)


@probe
def commit_after_failed_read():
    results = {}
    for name, step in {
        "illegal": lambda t: t.get(b"\xff/x"),
        "illegal_range": lambda t: t.get_range(b"\xff/x", b"\xff/y", 1),
        "long": lambda t: t.get(LONG),
    }.items():
        transaction = fresh()
        results[name] = outcome(lambda: step(transaction)), outcome(lambda: transaction.commit())
    return results


@probe
def sizes():
    steps = {
        "nothing": lambda t: None,
        "set": lambda t: t.set(b"abc", b"12345"),
        "set_twice": lambda t: (t.set(b"abc", b"12345"), t.set(b"abc", b"1")),
        "clear": lambda t: t.clear(b"abc"),
        "clear_range": lambda t: t.clear_range(b"abc", b"abcdef"),
        "clear_nothing": lambda t: t.clear_range(b"abc", b"abc"),
        "add": lambda t: t.add(b"abc", b"12345"),
        "read_conflict": lambda t: t.add_read_conflict_range(b"abc", b"abcdef"),
        "read_conflict_key": lambda t: t.add_read_conflict_key(b"abc"),
        "write_conflict": lambda t: t.add_write_conflict_range(b"abc", b"abcdef"),
        "exempt": lambda t: (t.options.set_next_write_no_write_conflict_range(), t.set(b"abc", b"12345")),
        "read": lambda t: t.get(b"abc").wait(),
        "read_range": lambda t: t.get_range(b"abc", b"abd", 2).to_list(),
        "stamped_key": lambda t: t.set_versionstamped_key(b"abc" + bytes(14), b"12345"),
        "stamped_value": lambda t: t.set_versionstamped_value(b"abc", bytes(14)),
    }

    def measure(step):
        transaction = fresh()
        failed = outcome(lambda: step(transaction))
        return failed if isinstance(failed, str) else outcome(lambda: transaction.get_approximate_size())

    return {name: measure(step) for name, step in steps.items()}


@probe
def long_keys():
    results = {}
    for size in (9_999, 10_000, 10_001, 10_008, 10_009, 30_001):
        key = b"k" * size
        for name, step in {
            "set": lambda t: t.set(key, b""),
            "clear": lambda t: t.clear(key),
            "clear_range": lambda t: t.clear_range(key, key + b"\0"),
            "add": lambda t: t.add(key, b"1"),
            "get": lambda t: t.get(key).wait(),
            "get_range": lambda t: t.get_range(key, key + b"\0").to_list(),
            "get_key": lambda t: t.get_key(fdb.KeySelector.last_less_than(key)).wait(),
            "read_conflict": lambda t: t.add_read_conflict_range(key, key + b"\0"),
            "write_conflict": lambda t: t.add_write_conflict_range(key, key + b"\0"),
        }.items():
            transaction = fresh()
            results[f"{name}-{size}"] = (
                outcome(lambda: step(transaction)),
                outcome(lambda: transaction.commit()),
            )
    return results


@probe
def long_system_keys():
    results = {}
    for size in (10_001, 29_999, 30_000, 30_001):
        transaction = fresh("set_access_system_keys")
        assign(transaction, b"\xff/probe" + b"k" * (size - 7), b"")
        results[size] = outcome(lambda: transaction.get(b"a"))
    return results


@probe
def value_limits():
    results = {}
    for size in (100_000, 100_001):
        for name in ("set", "add", "byte_max", "append_if_fits"):
            transaction = fresh()
            getattr(transaction, name)(b"v", b"v" * size)
            results[f"{name}-{size}"] = outcome(lambda: transaction.commit())
    return results


@probe
def disabling_own_writes_late():
    results = {}
    for name, step in {
        "fresh": lambda t: None,
        "read": lambda t: t.get(b"a").wait(),
        "write": lambda t: t.set(b"a", b"5"),
        "clear": lambda t: t.clear(b"a"),
        "conflict": lambda t: t.add_read_conflict_key(b"a"),
        "version": lambda t: t.get_read_version().wait(),
    }.items():
        transaction = fresh()
        step(transaction)
        results[name] = (
            outcome(lambda: transaction.options.set_read_your_writes_disable()),
            outcome(lambda: transaction.get(b"a")),
        )
    return results


@probe
def snapshot_visibility_counts():
    results = {}
    for plan in ("", "e", "d", "dd", "dde", "ddee", "ed", "eed", "ddeee"):
        transaction = fresh()
        for step in plan:
            {
                "e": transaction.options.set_snapshot_ryw_enable,
                "d": transaction.options.set_snapshot_ryw_disable,
            }[step]()
        transaction[b"a"] = b"own"
        results[plan] = outcome(lambda: transaction.snapshot.get(b"a")), outcome(lambda: transaction.get(b"a"))
    return results


@probe
def option_errors():
    results = {}
    for code, value in (
        (500, None),
        (500, b"abc"),
        (500, struct.pack("<q", -5)),
        (501, struct.pack("<q", -5)),
        (501, struct.pack("<q", -1)),
        (502, struct.pack("<q", -5)),
        (503, struct.pack("<q", 1)),
        (503, struct.pack("<q", 10_000_001)),
        (30, b"x"),
        (51, b"x"),
        (301, b"x"),
        (999_999, None),
        (601, b"abc"),
        (714, b"1"),
        (405, None),
    ):
        transaction = fresh()
        returned = outcome(lambda: option(transaction, code, value))
        results[f"{code}-{value}"] = returned, outcome(lambda: transaction.get(b"a"))
    return results


@probe
def stamps():
    committed, read_only = fresh(), fresh()
    committed[b"s"] = b"1"
    stamp, nothing = committed.get_versionstamp(), read_only.get_versionstamp()
    committed.commit().wait()
    read_only.commit().wait()
    lost, loser = None, fresh()
    loser.get(b"a").wait()
    loser[b"b"] = b"9"
    lost = loser.get_versionstamp()
    winner = fresh()
    winner[b"a"] = b"1"
    winner.commit().wait()
    return (
        len(outcome(lambda: stamp)),
        outcome(lambda: nothing),
        outcome(lambda: loser.commit()),
        outcome(lambda: lost),
    )


@probe
def stamp_templates():
    results = {}
    width = struct.calcsize("<L")
    for body, position in ((b"", 0), (b"abc", 3), (b"abc", 4), (b"abc", -1), (b"\xff", 1), (b"abc", 0)):
        for name in ("set_versionstamped_key", "set_versionstamped_value"):
            template = body + bytes(10) + struct.pack("<i", position)
            transaction = fresh()
            step = {
                "set_versionstamped_key": lambda: transaction.set_versionstamped_key(template, b"v"),
                "set_versionstamped_value": lambda: transaction.set_versionstamped_value(b"sv", template),
            }[name]
            results[f"{name}-{body}-{position}-{width}"] = outcome(step), outcome(lambda: transaction.commit())
    for name in ("set_versionstamped_key", "set_versionstamped_value"):
        for template in (b"", b"abc", bytes(13)):
            transaction = fresh()
            getattr(transaction, name)(template, template)
            results[f"{name}-{template}"] = outcome(lambda: transaction.commit())
    return results


@probe
def unreadable_keys():
    transaction = fresh()
    transaction.set_versionstamped_value(b"sv", bytes(14))
    transaction.set_versionstamped_key(b"sk" + bytes(10) + struct.pack("<L", 2), b"v")
    return {
        "value": outcome(lambda: transaction.get(b"sv")),
        "before": outcome(lambda: transaction.get(b"sa")),
        "inside": outcome(lambda: transaction.get(b"sk" + bytes(10))),
        "range": outcome(lambda: transaction.get_range(b"s", b"t")),
        "limited": outcome(lambda: transaction.get_range(b"a", b"t", 1)),
        "reverse": outcome(lambda: transaction.get_range(b"a", b"t", 1, True)),
        "get_key": outcome(lambda: transaction.get_key(fdb.KeySelector.first_greater_than(b"s"))),
        "commit": outcome(lambda: transaction.commit()),
    }


@probe
def bypassing_unreadable():
    transaction = fresh("set_bypass_unreadable")
    transaction.set_versionstamped_value(b"sv", b"xy" + bytes(10) + struct.pack("<L", 2))
    transaction.set_versionstamped_key(b"sk" + bytes(10) + struct.pack("<L", 2), b"v")
    replaced = fresh("set_bypass_unreadable")
    replaced.set_versionstamped_value(b"sv", b"xy" + bytes(10) + struct.pack("<L", 2))
    replaced[b"sv"] = b"set"
    combined = fresh("set_bypass_unreadable")
    combined.set_versionstamped_value(b"sv", b"xy" + bytes(10) + struct.pack("<L", 2))
    combined.append_if_fits(b"sv", b"!")
    return {
        "stamped_key": outcome(lambda: transaction.get(b"sk" + bytes(10))),
        "combined": outcome(lambda: combined.get(b"sv")),
        "replaced": outcome(lambda: replaced.get(b"sv")),
        "value": outcome(lambda: transaction.get(b"sv")),
        "range": outcome(lambda: transaction.get_range(b"s", b"t")),
        "commit": outcome(lambda: transaction.commit()),
        "after": [(key[:2], value[:2]) for key, value in outcome(lambda: db.get_range(b"s", b"t"))],
    }


@probe
def conflict_range_keys():
    results = {}
    for options in ((), ("set_read_your_writes_disable",)):
        transaction = fresh(*options)
        transaction.get(b"a").wait()
        transaction.get_range(b"b", b"c").to_list()
        transaction[b"x"] = b"1"
        transaction.add_write_conflict_range(b"y", b"z")
        for name in ("read", "write"):
            begin = b"\xff\xff/transaction/%s_conflict_range/" % name.encode()
            results[f"{len(options)}-{name}"] = outcome(lambda: transaction.get_range(begin, begin + b"\xff"))
    loser = fresh()
    outcome(lambda: loser.options.set_report_conflicting_keys())
    loser.get(b"a").wait()
    loser.get(b"c").wait()
    loser[b"b"] = b"9"
    db[b"a"] = b"1"
    begin = b"\xff\xff/transaction/conflicting_keys/"
    results["commit"] = outcome(lambda: loser.commit())
    results["conflicting"] = outcome(lambda: loser.get_range(begin, begin + b"\xff"))
    results["retry"] = outcome(lambda: loser.on_error(1020))
    results["afterwards"] = outcome(lambda: loser.get_range(begin, begin + b"\xff"))
    return results


@probe
def metadata_version():
    key = b"\xff/metadataVersion"
    results = {}
    for name, step in {
        "set": lambda t: t.set(key, b""),
        "clear": lambda t: t.clear(key),
        "stamp": lambda t: t.set_versionstamped_value(key, bytes(14)),
        "filled": lambda t: t.set_versionstamped_value(key, b"x" + bytes(13)),
    }.items():
        transaction = fresh()
        results[name] = outcome(lambda: step(transaction)), outcome(lambda: transaction.commit())
    results["get"] = type(alone(lambda t: t.get(key))).__name__
    results["conflict"] = alone(lambda t: (t.add_read_conflict_key(key), t.get(b"a").wait())[0])
    return results


@probe
def addresses():
    found = alone(lambda t: b" ".join(fdb.locality.get_addresses_for_key(t, b"a").wait()))
    return found if isinstance(found, str) else found.count(b":")


@probe
def costs():
    results = {}
    for name, step in {
        "nothing": lambda t: None,
        "read": lambda t: t.get(b"a").wait(),
        "missing": lambda t: t.get(b"none").wait(),
        "rows": lambda t: t.get_range(b"bulk", b"bulk~").to_list(),
        "write": lambda t: t.set(b"a", b"v" * 5000),
        "committed": lambda t: (t.set(b"a", b"v" * 5000), t.commit().wait()),
        "cleared": lambda t: (t.clear_range(b"x", b"y"), t.commit().wait()),
    }.items():
        transaction = fresh()
        failed = outcome(lambda: step(transaction))
        results[name] = failed if isinstance(failed, str) else outcome(lambda: raw(transaction, "fdb_transaction_get_total_cost"))
    return results


@probe
def database_options():
    pointer = ctypes.c_void_p()
    capi.fdb_create_database(CLUSTER.encode(), ctypes.byref(pointer))
    other = fdb.impl.Database(pointer)
    results = {}
    for code, value in (
        (500, struct.pack("<q", 1)),
        (500, struct.pack("<q", 0)),
        (503, struct.pack("<q", 100)),
        (503, struct.pack("<q", 10_000_000)),
        (27, None),
        (26, None),
        (999, None),
    ):
        existing = other.create_transaction()
        returned = outcome(
            lambda: capi.fdb_database_set_option(other.dpointer, code, value, 0 if value is None else len(value))
        )
        transaction = other.create_transaction()
        time.sleep(0.01)
        transaction[b"abc"] = b"own" + bytes(100)
        results[f"{code}-{value}"] = (
            returned,
            len(outcome(lambda: transaction.snapshot.get(b"abc")) or b""),
            outcome(lambda: existing.get(b"b")),
            outcome(lambda: transaction.commit()),
        )
    return results


@probe
def range_arguments():
    results = {}
    selector = fdb.KeySelector
    for name, step in {
        "zero": lambda t, reverse: t.get_range(b"a", b"z", 0, reverse),
        "inverted": lambda t, reverse: t.get_range(b"z", b"a", 0, reverse),
        "same": lambda t, reverse: t.get_range(b"a", b"a", 0, reverse),
        "crossed": lambda t, reverse: t.get_range(
            selector.last_less_than(b"c"), selector.first_greater_than(b"a"), 0, reverse
        ),
        "beyond": lambda t, reverse: t.get_range(b"a", b"\xff", 0, reverse),
        "outside": lambda t, reverse: t.get_range(b"a", b"\xff\x00", 0, reverse),
        "last": lambda t, reverse: t.get_range(
            selector.last_less_or_equal(b"b"), selector.first_greater_than(b"c"), 0, reverse
        ),
        "far": lambda t, reverse: t.get_range(
            selector.first_greater_than(b"a") + 1, selector.first_greater_than(b"a") + 100, 0, reverse
        ),
        "back": lambda t, reverse: t.get_range(
            selector.last_less_than(b"b") - 100, selector.first_greater_than(b"b"), 0, reverse
        ),
        "exact": lambda t, reverse: t.get_range(b"a", b"z", 0, reverse, fdb.StreamingMode.exact),
    }.items():
        for reverse in (False, True):
            transaction = fresh()
            transaction[b"bb"] = b"own"
            transaction.clear(b"d")
            results[f"{name}-{reverse}"] = outcome(lambda: step(transaction, reverse))
    return results


@probe
def raw_ranges():
    results = {}
    for mode in (-2, -1, 0, 1, 2, 3, 4, 9):
        for limit, target in ((0, 0), (3, 0), (0, 100), (3, 1), (-1, 0), (0, -1)):
            for iteration in (0, 1, 2, 3):
                transaction = fresh()
                future = fdb.impl.FutureKeyValueArray(
                    capi.fdb_transaction_get_range(
                        transaction.tpointer, b"bulk", 4, 0, 1, b"bulk~", 5, 0, 1, limit, target, mode, iteration, 0, 0
                    )
                )

                def run():
                    settle(future)
                    rows, count, more = future.wait()
                    return count, bool(more)

                results[f"{mode}/{limit}/{target}/{iteration}"] = outcome(run)
    return results


@probe
def key_selectors():
    results = {}
    for options in ((), ("set_read_system_keys",)):
        for key in (b"", b"a", b"bb", b"d", b"zz", b"\xff"):
            for equal in (False, True):
                for offset in (-9999, -1, 0, 1, 2, 9999):
                    transaction = fresh(*options)
                    transaction[b"bb"] = b"own"
                    found = outcome(lambda: transaction.get_key(fdb.KeySelector(key, equal, offset)))
                    results[f"{len(options)}-{key}-{equal}-{offset}"] = (
                        "system" if isinstance(found, bytes) and found.startswith(b"\xff") and options else found
                    )
    return results


@probe
def conflict_ranges():
    results = {}
    for name, step in {
        "read_outside": lambda t: t.add_read_conflict_range(b"a", b"\xff\xff"),
        "write_outside": lambda t: t.add_write_conflict_range(b"a", b"\xff\xff"),
        "read_edge": lambda t: t.add_read_conflict_range(b"a", b"\xff"),
        "inverted": lambda t: t.add_read_conflict_range(b"b", b"a"),
        "empty": lambda t: t.add_write_conflict_range(b"b", b"b"),
        "write_only": lambda t: t.add_write_conflict_range(b"b", b"c"),
        "read_only": lambda t: t.add_read_conflict_range(b"b", b"c"),
    }.items():
        transaction = fresh()
        results[name] = (
            outcome(lambda: step(transaction)),
            outcome(lambda: transaction.get(b"a")),
            outcome(lambda: transaction.commit()),
            outcome(lambda: transaction.get_committed_version() > 0),
        )
    return results


@probe
def illegal_writes():
    results = {}
    for options in ((), ("set_read_system_keys",), ("set_access_system_keys",)):
        for key in (b"\xff", b"\xff/probe", b"\xff\xff", b"\xff\xff/x"):
            for name, step in {
                "set": lambda t: t.set(key, b""),
                "clear": lambda t: t.clear(key),
                "add": lambda t: t.add(key, b"1"),
                "get": lambda t: t.get(key).wait(),
                "to": lambda t: t.clear_range(b"zzz", key),
                "watch": lambda t: settle(t.watch(key), 0.05),
            }.items():
                transaction = fresh(*options)
                results[f"{len(options) and options[0]}-{key}-{name}"] = (
                    outcome(lambda: step(transaction)),
                    outcome(lambda: transaction.get(b"a")),
                )
    return results


@probe
def mutation_types():
    results = {}
    for code in range(0, 30):
        transaction = fresh()
        capi.fdb_transaction_atomic_op(transaction.tpointer, b"mt", 2, bytes(14), 14, code)
        results[code] = outcome(lambda: transaction.commit())
    return results


@probe
def predicates():
    return [
        code
        for code in range(0, 5000)
        if any(capi.fdb_error_predicate(kind, code) for kind in (50000, 50001, 50002))
    ], [
        (kind, code)
        for kind in (50001, 50002)
        for code in range(0, 5000)
        if capi.fdb_error_predicate(kind, code)
    ]


@probe
def retries():
    return {
        code: alone(lambda t: t.on_error(code))
        for code in (0, 1, 1000, 1007, 1009, 1020, 1021, 1025, 1031, 1037, 1038, 1039, 1042, 1051, 1078, 1213, 1223, 2000, 2101)
    }


@probe
def retry_limits():
    results = {}
    for limit in (0, 1, 2, -1):
        transaction = fresh()
        results[f"set-{limit}"] = outcome(lambda: transaction.options.set_retry_limit(limit))
        results[limit] = [outcome(lambda: transaction.on_error(1020)) for _ in range(4)]
        transaction.reset()
        results[f"reset-{limit}"] = outcome(lambda: transaction.on_error(1020))
    return results


@probe
def options_across_retries():
    results = {}
    for name, value in {"set_snapshot_ryw_disable": (), "set_access_system_keys": (), "set_retry_limit": (1,)}.items():
        transaction = fresh()
        getattr(transaction.options, name)(*value)
        transaction.on_error(1020).wait()
        transaction[b"a"] = b"own"
        results[name] = (
            outcome(lambda: transaction.snapshot.get(b"a")),
            outcome(lambda: transaction.on_error(1020)),
            outcome(lambda: transaction.get(b"\xff/none")),
        )
    return results


@probe
def timeouts():
    transaction = fresh()
    transaction.options.set_timeout(1)
    time.sleep(0.05)
    first = outcome(lambda: transaction.get(b"a"))
    retried = outcome(lambda: transaction.on_error(1020))
    transaction.reset()
    after_reset = outcome(lambda: transaction.get(b"a"))
    late = fresh()
    time.sleep(0.05)
    late.options.set_timeout(10)
    return first, retried, after_reset, outcome(lambda: late.get(b"a"))


@probe
def split_points():
    results = {}
    for chunk in (-1, 0, 1, 1000, 100_000_000):
        results[chunk] = alone(lambda t: t.get_range_split_points(b"a", b"b", chunk))
    results["empty"] = alone(lambda t: t.get_range_split_points(b"a", b"a", 100))
    results["outside"] = alone(lambda t: t.get_range_split_points(b"a", b"\xff\xff", 100))
    results["estimate_outside"] = type(
        alone(lambda t: t.get_estimated_range_size_bytes(b"a", b"\xff\xff"))
    ).__name__
    results["inverted"] = alone(lambda t: t.get_range_split_points(b"b", b"a", 100))
    return results


@probe
def watches():
    disabled = fresh("set_read_your_writes_disable")
    limited = fresh()
    db.options.set_max_watches(1)
    pending = [limited.watch(b"w1"), limited.watch(b"w2")]
    limited.commit().wait()
    time.sleep(0.05)
    crowded = sorted(str(outcome(lambda: settle(watch, 0.1))) for watch in pending)
    del pending
    db.options.set_max_watches(10_000)
    changed = fresh()
    changed[b"w3"] = b"1"
    own = changed.watch(b"w3")
    changed.commit().wait()
    quiet = outcome(lambda: settle(own, 0.1))
    db[b"w3"] = b"2"
    return outcome(lambda: disabled.watch(b"a")), crowded, quiet, outcome(lambda: settle(own))


@probe
def special_keys():
    results = {}
    for key in (
        b"\xff\xff",
        b"\xff\xff/",
        b"\xff\xff/nothing",
        b"\xff\xff/tracing/nothing",
        b"\xff\xff/tracing/transaction_id",
        b"\xff\xff/status/json",
        b"\xff\xff/connection_string",
        b"\xff\xff/cluster_file_path",
        b"\xff\xff/management/tenant/map/none",
        b"\xff\xff/management/nothing",
        b"\xff\xff/error_message",
        b"\xff\xff/transaction/conflicting_keys/",
        b"\xff\xff/transaction/read_conflict_range/",
        b"\xff\xff/worker_interfaces/",
        b"\xff\xff/metrics/health/aggregate",
    ):
        value = alone(lambda t: t.get(key))
        results[f"get-{key}"] = value if isinstance(value, str) or value is None else "present"
        for name, enabled in {"closed": (), "open": ("set_special_key_space_enable_writes",)}.items():
            for action in ("set", "clear"):
                transaction = fresh()
                for each in enabled:
                    option(transaction, 714, None)
                step = {
                    "set": lambda: transaction.set(key, b""),
                    "clear": lambda: transaction.clear(key),
                }[action]
                results[f"{name}-{action}-{key}"] = outcome(step), outcome(lambda: transaction.get(b"a"))
    return results


@probe
def special_ranges():
    results = {}
    for begin, end in (
        (b"\xff\xff", b"\xff\xff\xff"),
        (b"\xff\xff/tracing/", b"\xff\xff/tracing0"),
        (b"\xff\xff/tracing/a", b"\xff\xff/tracing/b"),
        (b"\xff\xff/management/", b"\xff\xff/management0"),
        (b"\xff\xff/management/tenant/map/", b"\xff\xff/management/tenant/map0"),
        (b"\xff\xff/nothing/", b"\xff\xff/nothing0"),
        (b"a", b"\xff\xff/nothing0"),
        (b"\xff\xff/status/", b"\xff\xff/status0"),
    ):
        found = alone(lambda t: t.get_range(begin, end, 5))
        results[f"{begin}-{end}"] = [key for key, _ in found] if isinstance(found, list) else found
    return results


@probe
def tenants():
    if VERSION < 720:
        return None
    manager = fdb.tenant_management
    results = {}

    def act(name, step):
        results[name] = outcome(step)
        return results[name]

    early = db.open_tenant(b"probe")
    results["early"] = inside(early, lambda t: t.get(b"a"))
    results["early_commit"] = inside(early, lambda t: t.commit())
    act("create", lambda: manager.create_tenant(db, b"probe"))
    act("duplicate", lambda: manager.create_tenant(db, b"probe"))
    results["early_later"] = inside(early, lambda t: t.get(b"a"))
    late = db.open_tenant(b"probe")
    results["late"] = inside(late, lambda t: t.get(b"a"))
    stale = db.open_tenant(b"probe")
    act("stale_id", lambda: isinstance(settle(stale.get_id()), int))
    writer = late.create_transaction()
    writer[b"a"] = b"tenant"
    act("write", lambda: writer.commit())
    act("isolated", lambda: fresh().get(b"a"))
    act("nonempty", lambda: manager.delete_tenant(db, b"probe"))
    del late[b""  : b"\xff"]
    act("delete", lambda: manager.delete_tenant(db, b"probe"))
    act("delete_again", lambda: manager.delete_tenant(db, b"probe"))
    results["deleted_read"] = inside(stale, lambda t: t.get(b"a"))
    results["deleted_size"] = inside(stale, lambda t: t.get_estimated_range_size_bytes(b"a", b"b"))
    results["deleted_split"] = inside(stale, lambda t: t.get_range_split_points(b"a", b"b", 100))
    results["deleted_empty_range"] = inside(stale, lambda t: t.get_range(b"b", b"a"))
    blind = stale.create_transaction()
    blind[b"a"] = b"x"
    act("deleted_write", lambda: blind.commit())
    act("recreate", lambda: manager.create_tenant(db, b"probe"))
    results["recreated_read"] = inside(stale, lambda t: t.get(b"a"))
    results["system"] = inside(stale, lambda t: t.get(b"\xff/x"))
    current = db.open_tenant(b"probe")
    results["current"] = inside(current, lambda t: t.get(b"a"))
    results["current_system"] = inside(current, lambda t: t.get(b"\xff/x"))
    status = inside(current, lambda t: t.get(b"\xff\xff/status/json"))
    results["current_special"] = "present" if isinstance(status, bytes) else status
    tenant_tr = current.create_transaction()
    act("access", lambda: tenant_tr.options.set_access_system_keys())
    act("access_read", lambda: tenant_tr.get(b"a"))
    results["key"] = inside(current, lambda t: t.get_key(fdb.KeySelector.first_greater_than(b"zz")))
    results["first"] = inside(current, lambda t: t.get_key(fdb.KeySelector.last_less_than(b"a")))
    for name in (b"", b"\xffx", b"n" * 200):
        act(f"name-{name[:2]}", lambda: manager.create_tenant(db, name))
        outcome(lambda: manager.delete_tenant(db, name))
    metadata = [json.loads(row.value) for row in manager.list_tenants(db, b"", b"\xff", 10)]
    results["fields"] = [sorted(entry) for entry in metadata]
    results["prefix"] = [sorted(entry["prefix"]) for entry in metadata]
    for option_name in ("set_raw_access", "set_read_system_keys", "set_lock_aware"):
        limited = current.create_transaction()
        act(option_name, lambda: getattr(limited.options, option_name)())
        act(f"{option_name}_read", lambda: limited.get(b"a"))
    for key in (
        b"\xff\xff/tracing/token",
        b"\xff\xff/connection_string",
        b"\xff\xff/management/tenant/map/probe",
        b"\xff\xff/transaction/read_conflict_range/",
        b"\xff\xff/nothing",
        b"\xff/metadataVersion",
    ):
        found = inside(current, lambda t: t.get(key))
        results[f"special-{key}"] = found if isinstance(found, str) or found is None else "present"
    reader = current.create_transaction()
    results["read"] = outcome(lambda: reader.get(b"a"))
    results["read_commit"] = outcome(lambda: reader.commit())
    missing = db.open_tenant(b"missing").create_transaction()
    results["missing_read"] = outcome(lambda: missing.get(b"a"))
    results["missing_commit"] = outcome(lambda: missing.commit())
    act("cleanup", lambda: manager.delete_tenant(db, b"probe"))
    return results


@probe
def operations_that_fix_the_read_version():
    operations = {
        "nothing": lambda t: None,
        "get": lambda t: t.get(b"a").wait(),
        "get_absent": lambda t: t.get(b"none").wait(),
        "get_snapshot": lambda t: t.snapshot.get(b"a").wait(),
        "get_own": lambda t: (t.set(b"own", b"1"), t.get(b"own").wait()),
        "get_cleared": lambda t: (t.clear(b"own"), t.get(b"own").wait()),
        "get_key": lambda t: t.get_key(fdb.KeySelector.first_greater_than(b"a")).wait(),
        "get_key_itself": lambda t: t.get_key(fdb.KeySelector.first_greater_or_equal(b"a")).wait(),
        "range": lambda t: t.get_range(b"a", b"c").to_list(),
        "range_empty": lambda t: t.get_range(b"a", b"a").to_list(),
        "range_inverted": lambda t: t.get_range(b"c", b"a").to_list(),
        "range_cleared": lambda t: (t.clear_range(b"a", b"c"), t.get_range(b"a", b"c").to_list()),
        "estimated_size": lambda t: t.get_estimated_range_size_bytes(b"a", b"c").wait(),
        "split_points": lambda t: t.get_range_split_points(b"a", b"c", 100).wait(),
        "approximate_size": lambda t: t.get_approximate_size().wait(),
        "addresses": lambda t: fdb.locality.get_addresses_for_key(t, b"a").wait(),
        "conflict_key": lambda t: t.add_read_conflict_key(b"a"),
        "watch": lambda t: t.watch(b"a"),
        "metadata_version": lambda t: t.get(b"\xff/metadataVersion").wait(),
        "atomic": lambda t: t.add(b"counter", b"\x01"),
        "status": lambda t: t.get(b"\xff\xff/status/json").wait(),
        "cluster_file": lambda t: t.get(b"\xff\xff/cluster_file_path").wait(),
        "conflicting_keys": lambda t: t.get_range(b"\xff\xff/transaction/conflicting_keys/", b"\xff\xff/transaction/conflicting_keys/\xff").to_list(),
        "commit": lambda t: t.commit().wait(),
        "version": lambda t: t.get_read_version().wait(),
    }
    if VERSION >= 710:
        outcome(lambda: fdb.tenant_management.create_tenant(db, b"versions"))
        tenant = db.open_tenant(b"versions")
        begin = {"database": fresh, "tenant": lambda: tenant.create_transaction()}
    else:
        begin = {"database": fresh}
    current = db.create_transaction()
    version = current.get_read_version().wait()
    results = {}
    for (place, start), (name, step) in itertools.product(begin.items(), operations.items()):
        transaction = start()
        outcome(lambda: step(transaction))
        outcome(lambda: transaction.set_read_version(version))
        results[f"{place} {name}"] = outcome(lambda: transaction.get_read_version().wait() == version)
        transaction = start()
        outcome(lambda: step(transaction))
        outcome(lambda: transaction.set_read_version(1))
        results[f"{place} {name} then_old"] = outcome(lambda: (transaction.get(b"d").wait(), "read")[1])
        transaction = start()
        outcome(lambda: transaction.set_read_version(1))
        used = outcome(lambda: step(transaction))
        results[f"{place} old_then {name}"] = used if isinstance(used, str) else "accepted"
    if VERSION >= 710:
        outcome(lambda: fdb.tenant_management.delete_tenant(db, b"versions"))
    return results


@probe
def selector_ranges_over_own_writes():
    def cleared(transaction):
        transaction.clear_range(b"a", b"c")

    def written(transaction):
        cleared(transaction)
        for key in (b"a1", b"a5", b"b", b"b5"):
            transaction[key] = b"own"

    def from_the_start(transaction):
        transaction.clear_range(b"", b"b5")

    def to_the_end(transaction):
        transaction.clear_range(b"a5", b"\xff")

    current = db.create_transaction()
    version = current.get_read_version().wait()
    conflicts = b"\xff\xff/transaction/read_conflict_range/"
    offsets = (-6, -1, 0, 1, 2, 7)
    results = {}
    for prepare, keys, first, last, reverse in itertools.product(
        (cleared, written, from_the_start, to_the_end), ((b"a3", b"b3"), (b"b3", b"a3")), offsets, offsets, (False, True)
    ):
        transaction = fresh()
        prepare(transaction)
        begin, end = (fdb.KeySelector(key, False, offset) for key, offset in zip(keys, (first, last)))
        rows = outcome(lambda: transaction.get_range(begin, end, limit=4, reverse=reverse).to_list())
        ranges = outcome(lambda: transaction.get_range(conflicts, conflicts + b"\xff").to_list()) if VERSION >= 630 else None
        outcome(lambda: transaction.set_read_version(version))
        version_free = outcome(lambda: transaction.get_read_version().wait() == version)
        name = f"{prepare.__name__} {keys[0].decode()} {first} {last} {'reverse' if reverse else 'forward'}"
        results[name] = rows, ranges, version_free
    return results


@probe
def broken_cluster_files():
    contents = {
        "missing": None,
        "empty": "",
        "garbage": "not a cluster file",
        "no-coordinators": "abc:def@",
        "bad-port": "abc:def@127.0.0.1:port",
        "commented": f"# comment\n{Path(CLUSTER).read_text()}",
    }
    results = {}
    with tempfile.TemporaryDirectory() as directory:
        for name, text in contents.items():
            path = Path(directory) / name
            if text is not None:
                path.write_text(text)
            reading, writing = (fdb.open(str(path)).create_transaction() for _ in range(2))
            writing[b"broken"] = b"x"
            results[f"{name} read"] = outcome(lambda: reading.get(b"absent"))
            results[f"{name} version"] = outcome(lambda: reading.get_read_version().wait() > 0)
            results[f"{name} commit"] = outcome(lambda: writing.commit())
    return results


@probe
def transaction_size_limits():
    results = {}
    for limit in (31, 32, 100, 300):
        transaction = fresh()
        results[f"set-{limit}"] = outcome(lambda: transaction.options.set_size_limit(limit))
        transaction[b"abc"] = b"v" * 50
        results[limit] = outcome(lambda: transaction.commit())
    big = fresh()
    for index in range(101):
        big[b"big%d" % index] = b"v" * 100_000
    results["big"] = outcome(lambda: big.commit())
    return results


selected = set(sys.argv[3:])
for run in PROBES:
    if not selected or run.__name__ in selected:
        write({b"a": b"1", b"b": b"2", b"c": b"3", b"d": b"4", **{b"bulk%04d" % i: b"x" * 40 for i in range(3000)}})
        try:
            answer = run()
        except fdb.FDBError as error:
            answer = f"stopped at line {error.__traceback__.tb_next.tb_lineno} with E{error.code}"
        lines = answer.items() if isinstance(answer, dict) else [("", answer)]
        for name, value in lines:
            print(f"{run.__name__} {name} = {value!r}", flush=True)
