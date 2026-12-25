GRID = "selector_ranges_over_own_writes to_the_end"
ACCEPTED = {
    "bypassing_unreadable combined": "the official client fails with 1000; this one returns the pending value",
    "bypassing_unreadable value": "below API 520 the stamped key in this probe covers every key",
    "costs rows": "counts pages fetched, which depends on how each client splits a range",
    "special_keys get-b'\\xff\\xff/metrics/health/aggregate'": "metrics are not implemented and return 2108",
    "special_ranges b'\\xff\\xff/management/'": "only the tenant map is implemented under management",
    "split_points empty": "the official client fails an internal assertion (4100)",
}
ACCEPTED.update(
    {
        f"{GRID} a3 {first} {last} ": "the conflict range is wider and starts at the first key"
        for first, last in [(-6, -6), (-1, -6), (-1, -1), (0, -6), (0, -1)]
    }
)
ACCEPTED.update(
    {
        f"{GRID} b3 1 {last} ": "the official client reads although its own clear makes the range empty"
        for last in (2, 7)
    }
)


def reason(line):
    return next((why for name, why in ACCEPTED.items() if line.startswith(name)), None)
