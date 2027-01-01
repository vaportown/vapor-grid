"""Run a fixed Grid inventory as eligible workers become free.

Use Python 3.11+ and native Grid 2027.1.1+2 or later. The command line starts
local workers. To supply your own trusted connections, call dispatch() with
one Worker per slot. A worker owns its checkout, driver, and admission checks.
"""

from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
import json
import math
from queue import Empty, Queue
import subprocess
import sys
from threading import Event, Lock
import time
from types import MappingProxyType

DAY_MS = 86_400_000
INVENTORY_LIMIT = 2 * 1024**2
MATRIX_LIMIT = 480 * 1024
Execute = Callable[[int], dict]
Serve = Callable[[Execute], None]


class Unavailable(Exception):
    """An adapter may decline before calling serve. A lost reply stops the run."""


@dataclass(frozen=True)
class Worker:
    """Call serve(execute) once when ready. Return only after cleanup.

    execute(k) runs Grid shard k against the schedule's inventory and returns
    its parsed receipt. Use plan.work for a grouped schedule. Set timeouts on
    your transport. After each result, available() can release the slot.
    Once no unassigned shard fits, serve returns so the adapter can release
    its resources while other workers finish. Cleanup must succeed.

    By default a worker accepts every case at its inventory duration.
    Supply case_ms to give a duration in milliseconds for each case or
    None for each unsupported one. A worker must accept a whole shard.
    Grid skips connect when the worker cannot run any of the shards.
    """

    connect: Callable[[Serve], None]
    ready_ms: int = 0
    overhead_ms: int = 0
    case_ms: Mapping[str, int | None] | None = None
    available: Callable[[], bool] | None = None

    def snapshot(self):
        if self.case_ms is None:
            return self
        require(isinstance(self.case_ms, Mapping), "provide case durations as a mapping")
        return replace(self, case_ms=MappingProxyType(dict(self.case_ms)))


def unique_fields(pairs):
    fields = dict(pairs)
    require(len(fields) == len(pairs), "repeated JSON field")
    return fields


def encode(obj):
    return json.dumps(obj, separators=(",", ":")).encode()


def grid_json(grid, args, obj):
    output = subprocess.check_output([grid, *args], input=encode(obj))
    return json.loads(output, object_pairs_hook=unique_fields)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def separate_shared(groups, count, base, costs):
    """Split off cases another worker can take. The original worker can take either part."""

    def split(names):
        total = sum(base[k] for k in names)
        best = (0, None)
        for row in costs:
            shared = sum(base[k] for k in names if row[k] is not None)
            # Maximize the duration of the smaller side. A worker that
            # can take everything or nothing scores zero.
            score = min(shared, total - shared)
            if score > best[0]:
                best = score, row
        return best

    options = [split(names) for names in groups]
    while len(groups) < count:
        i = max(range(len(groups)), key=lambda j: options[j][0])
        _, row = options[i]
        if row is None:
            break
        names = groups[i]
        groups[i] = [k for k in names if row[k] is not None]
        groups.append([k for k in names if row[k] is None])
        options[i] = split(groups[i])
        options.append(split(groups[-1]))


def shard_cost(names, row):
    if all(row[k] is not None for k in names):
        return sum(row[k] for k in names)
    return None


def forecast(grid, workers, costs, parts):
    """Estimate finish time and the largest startup among the selected slots."""
    cases = []
    for part in parts:
        times = []
        for worker, row in zip(workers, costs):
            ms = shard_cost(part["cases"], row)
            times.append(None if ms is None else min(DAY_MS, ms + worker.overhead_ms))
        cases.append({"id": str(part["shard"]), "ms": times})
    request = {
        "revision": parts[0]["revision"],
        "workers": [{"ready_ms": w.ready_ms, "time_percent": 100} for w in workers],
        "cases": cases,
    }
    placed = grid_json(grid, ["matrix", str(len(workers))], request)["include"]
    used = (workers[p["shard"] - 1] for p in placed)
    return max(p["estimated_ms"] for p in placed), max(w.ready_ms + w.overhead_ms for w in used)


def grouped_inventory(grid, work, count, workers, base, costs, parts, limit):
    """Keep every eligible backup when splitting a group by worker speed."""
    by_support = {}
    for name in sorted(base):
        slots = tuple(i for i, times in enumerate(costs) if times[name] is not None)
        require(slots, f"no worker can run case {name}")
        by_support.setdefault(slots, []).append(name)
    groups = list(by_support.values())

    def partition(inventory, size):
        return grid_json(grid, ["matrix", str(size)], inventory)["include"]

    def placement(*, optional):
        # The optional comparison charges the first shard at connection time.
        delays = [w.ready_ms + (w.overhead_ms if optional else 0) for w in workers]
        provisional = dict(
            work,
            workers=[{"ready_ms": min(DAY_MS, t), "time_percent": 100} for t in delays],
            cases=[{"id": k, "ms": [row[k] for row in costs]} for k in base],
        )
        if optional and len(encode(provisional)) > INVENTORY_LIMIT:
            return []
        return grid_json(grid, ["matrix", str(len(workers))], provisional)["include"]

    if len(groups) > count:
        # One provisional position per worker guarantees a common destination
        # for every group. The live scheduler can pick any eligible worker.
        packed = [part["cases"] for part in placement(optional=False)]
        if len(packed) < count:
            separate_shared(packed, count, base, costs)
        inventory = split_groups(work, count, base, packed)
    else:
        inventory = work if len(groups) == 1 else split_groups(work, count, base, groups)
    original = parts if inventory is work else partition(inventory, count)
    fallback = inventory, original, False, count
    if len(groups) >= limit or len(base) <= count:
        return fallback
    if not any(len(slots) > 1 and len(names) > 1 for slots, names in by_support.items()):
        return fallback
    if all(row == costs[0] for row in costs) and len({(w.ready_ms, w.overhead_ms) for w in workers}) == 1:
        return fallback

    # Each matrix lists every name once. A wider split can fit the input
    # budget and exceed the output budget, so check both widths.
    names_size = len(encode(list(base)))

    def fits(size):
        empty = dict(parts[0], cases=[], estimated_ms=2**64 - 1, shard=size)
        return len(encode({"include": [empty] * size})) + names_size <= MATRIX_LIMIT

    if not fits(count):
        return fallback

    # Every layout must reach a worker in each support set. If even
    # this lower bound with one extra start misses the target, stop here.
    before = None
    if len(groups) >= count:
        before, _ = forecast(grid, workers, costs, original)
        start = [w.ready_ms + w.overhead_ms for w in workers]
        if before <= 2 * max(min(start[i] for i in slots) for slots in by_support):
            return fallback

    # Split each support set by the worker the case matrix prefers. Never
    # combine different support sets to make this optional split fit.
    placed = placement(optional=True)
    if not placed:
        return fallback
    owners = {k: p["shard"] for p in placed for k in p["cases"]}
    candidate = []
    for group in groups:
        buckets = {}
        for k in group:
            buckets.setdefault(owners[k], []).append(k)
        candidate.extend(buckets.values())
    # Try only the positions these groups need. The limit does not ask
    # for more workers or for a separate process per case.
    size = max(count, len(candidate))
    if len(candidate) <= len(groups) or size > limit or (size > count and not fits(size)):
        return fallback
    alternative = split_groups(work, size, base, candidate)
    if len(encode(alternative)) > INVENTORY_LIMIT:
        return fallback
    trial = partition(alternative, size)
    if before is None:
        before, _ = forecast(grid, workers, costs, original)
    after, startup = forecast(grid, workers, costs, trial)
    # A worker can arrive late. Keep the ordinary split unless the saving
    # can absorb one more startup and a shard's overhead on any chosen slot.
    if after + startup < before:
        return alternative, trial, True, size
    return fallback


def split_groups(work, count, base, groups):
    # Give each group a position, then divide the heaviest remaining loads.
    # Positions here are shard numbers. No connection has been opened.
    weights = [sum(base[k] for k in group) for group in groups]
    sizes = [1] * len(groups)
    for _ in range(min(count, len(base)) - len(groups)):
        options = (i for i, group in enumerate(groups) if sizes[i] < len(group))
        sizes[max(options, key=lambda i: weights[i] / sizes[i])] += 1

    # Use the native matrix format so shard and verify see the same grouping.
    cases = []
    first = 0
    for group, size in zip(groups, sizes):
        for k in group:
            row = [None] * count
            row[first:first + size] = [base[k]] * size
            cases.append({"id": k, "ms": row})
        first += size
    return dict(work, cases=cases, workers=[{"ready_ms": 0, "time_percent": 100} for _ in range(count)])


class Schedule:
    """One thread owns pending shards, assignments, and receipts.

    With group_by_support=True, let Grid compare groups based on worker
    timings before connecting. Supply max_shards to allow extra positions
    for cases with different costs. Use schedule.count and schedule.work
    for shard and verify.
    """

    def __init__(self, grid, work, count, workers, *, group_by_support=False, max_shards=None):
        workers = tuple(workers)
        require(
            type(count) is int and 1 <= len(workers) <= count <= 64,
            "choose 1 to 64 shards and no more slots than shards",
        )
        require(type(group_by_support) is bool, "expected group_by_support to be a boolean")
        require(
            max_shards is None or (
                group_by_support and type(max_shards) is int and count <= max_shards <= 64
            ),
            "use max_shards with group_by_support and choose a limit from the starting count to 64",
        )
        self.grid = grid
        self.count = count
        self._lock = Lock()
        self._used = False
        # Detach both inputs before the first call to Grid. A caller can edit
        # the original dictionaries while the matrix process is running.
        self._inventory = encode(work)
        work = self.work
        require("workers" not in work, "use an inventory without fixed worker positions")
        self.workers = tuple(worker.snapshot() for worker in workers)
        parts = grid_json(grid, ["matrix", str(count)], work)["include"]
        base = {case["id"]: case["ms"] for case in work["cases"]}
        estimates = []
        for worker in self.workers:
            costs = base if worker.case_ms is None else worker.case_ms
            require(
                all(
                    type(ms) is int and 0 <= ms <= DAY_MS
                    for ms in (worker.ready_ms, worker.overhead_ms)
                )
                and costs.keys() == base.keys()
                and all(ms is None or (type(ms) is int and 1 <= ms <= DAY_MS)
                        for ms in costs.values()),
                "provide a duration or None for every case on every worker",
            )
            estimates.append(costs)

        self._timed_split = False
        if group_by_support:
            grouped, parts, self._timed_split, self.count = grouped_inventory(
                grid, work, count, self.workers, base, estimates, parts, max_shards or count
            )
            if grouped is not work:
                self._inventory = encode(grouped)
        self.revision = work["revision"]
        self.pending = {p["shard"]: p for p in parts}
        self.running = {}
        self.receipts = {}
        self.arriving = set()
        self.unopened = set()
        self.ready_at = [worker.ready_ms for worker in self.workers]
        self.idle = set()
        self.ratios = [[] for _ in self.workers]
        self.costs = []
        self.eligible = {k: set() for k in self.pending}
        for slot, costs in enumerate(estimates):
            durations = {}
            for k, part in self.pending.items():
                if (ms := shard_cost(part["cases"], costs)) is not None:
                    durations[k] = ms
                    self.eligible[k].add(slot)
            self.costs.append(durations)
            if durations:
                self.arriving.add(slot)
        for k, slots in self.eligible.items():
            require(slots, f"no worker can run all cases in shard {k}")

    @property
    def work(self):
        """Return a copy of the inventory for shard and verify."""
        return json.loads(self._inventory, object_pairs_hook=unique_fields)

    def run(self, *, on_demand=False):
        """Run once. Every adapter must use self.work for shard.

        Set on_demand=True to prepare a worker only when the latest matrix
        gives it work. Count ready_ms from the request for that connection.
        Shards stay pending until a connected worker takes them.
        """
        require(type(on_demand) is bool, "expected on_demand to be a boolean")
        with self._lock:
            require(
                not (self._used or self.idle or self.running or self.receipts)
                and self.arriving == {i for i, costs in enumerate(self.costs) if costs},
                "schedule already used",
            )
            self._used = True
            if on_demand:
                self.unopened, self.arriving = self.arriving, set()
        return _run(self)

    def duration(self, slot, shard):
        # Give recent observations more weight than the starting estimate.
        samples = self.ratios[slot][-2:]
        scale = (1 + 3 * sum(samples)) / (1 + 3 * len(samples))
        duration = math.ceil(self.costs[slot][shard] * scale)
        return min(DAY_MS, self.workers[slot].overhead_ms + duration)

    def prepare(self, slot, now):
        self.unopened.remove(slot)
        self.arriving.add(slot)
        self.ready_at[slot] = now + self.workers[slot].ready_ms

    def deadlines(self):
        for slot in self.arriving:
            yield slot, self.ready_at[slot]
        for slot, (_, start, duration) in self.running.items():
            yield slot, start + duration

    def expected(self, now):
        return ((slot, due) for slot, due in self.deadlines() if due > now)

    def setup_time(self):
        times = (
            self.workers[i].ready_ms for i in self.unopened
            if not self.pending.keys().isdisjoint(self.costs[i])
        )
        return min(times, default=0)

    def next_change(self, now):
        if not self.pending:
            return None
        setup = self.setup_time()
        waits = [due for _, due in self.expected(now)] if self.idle else []
        if self.unopened:
            waits.extend(due + setup for _, due in self.deadlines() if due + setup > now)
        return min(waits, default=None)

    def propose(self, now):
        if not self.pending:
            return []
        candidates = self.idle | self.unopened
        active = candidates | self.arriving | self.running.keys()
        for k in self.pending:
            require(not self.eligible[k].isdisjoint(active), f"no available workers for shard {k}")
        if all(self.eligible[k].isdisjoint(candidates) for k in self.pending):
            return []
        # The second matrix places whole shard numbers. Its estimates can
        # change after every completion without changing the plan to verify.
        available = dict.fromkeys(self.idle, now)
        available.update(self.expected(now))
        for slot in self.unopened:
            available[slot] = now + self.workers[slot].ready_ms
        # A small overrun can make all running workers look unavailable.
        # Before paying for a connection, see if it would get work even
        # if the late slots returned immediately. Give them at most the
        # shortest remaining setup time. Idle slots need no such wait.
        setup = self.setup_time()
        late = {i: now for i, due in self.deadlines() if due <= now < due + setup}
        if late:
            preview = self._assignments(now, active, candidates, available | late)
            if not self.idle:
                return preview
            selected = {slot for slot, _ in preview}
            for slot in self.unopened - selected:
                del available[slot]
        assigned = self._assignments(now, active, candidates, available)
        if self._timed_split and assigned and self.idle and len(self.pending) > 1:
            # A late worker could return during the next shard. Only reorder
            # work if the same slots can start. Never open an extra connection.
            overdue = (self.arriving | self.running.keys()) - available.keys()
            if overdue:
                returned = available | dict.fromkeys(overdue, now)
                preview = self._assignments(now, active, candidates, returned)
                if {i for i, _ in assigned} == {i for i, _ in preview}:
                    return preview
        return assigned

    def _placements(self, now, slots, available, ready):
        # The last shard goes to the earliest finish, then the lowest slot.
        if len(ready) == 1:
            eligible = self.eligible[ready[0]].intersection(available)
            winner = min(eligible, key=lambda i: (available[i] + self.duration(i, ready[0]), i))
            return [(winner, ready)]

        # When every shard has one possible destination, only the order
        # within each slot remains to be decided.
        forced = {}
        for k in ready:
            eligible = self.eligible[k].intersection(available)
            if len(eligible) > 1:
                break
            slot, = eligible
            forced.setdefault(slot, []).append(k)
        else:
            return sorted(forced.items())

        request = {
            "revision": self.revision,
            "workers": [{"ready_ms": available[i] - now, "time_percent": 100} for i in slots],
            "cases": [
                {
                    "id": str(k),
                    "ms": [self.duration(i, k) if i in self.eligible[k] else None for i in slots],
                }
                for k in ready
            ],
        }
        plan = grid_json(self.grid, ["matrix", str(len(slots))], request)["include"]
        return [(slots[p["shard"] - 1], map(int, p["cases"])) for p in plan]

    def _assignments(self, now, active, candidates, available):
        slots = sorted(available)
        alternatives = active if self._timed_split else slots
        # An overdue worker may be the only one that can run a shard. Wait
        # for its reply without holding up work that other slots can take.
        ready = [k for k in self.pending if not self.eligible[k].isdisjoint(available)]
        if not ready:
            return []
        assignments = []
        for slot, group in self._placements(now, slots, available, ready):
            if slot not in candidates:
                continue

            def priority(k):
                own = self.duration(slot, k)
                others = [
                    self.duration(i, k) for i in alternatives if i != slot and i in self.eligible[k]
                ]
                # A late slot can take a shard it runs faster when it returns.
                # Choose this slot's best work first without waiting for it.
                exclusive = self.eligible[k].intersection(active) == {slot}
                return exclusive, min(others, default=own) - own, own, -k

            # Offer one shard per free worker. Leave the rest available.
            k = max(group, key=priority)
            assignments.append((slot, k))
        return assignments

    def start(self, slot, k, now):
        self.idle.remove(slot)
        self.running[slot] = k, now, self.duration(slot, k)
        return self.pending.pop(k)

    @staticmethod
    def validate(part, receipt):
        require(
            type(receipt) is dict
            and receipt.keys() == {"revision", "plan", "shard", "cases"}
            and type(receipt["shard"]) is int
            and all(receipt[key] == part[key] for key in ("revision", "plan", "shard"))
            and type(receipt["cases"]) is list
            and len(receipt["cases"]) == len(part["cases"])
            and all(
                type(c) is dict and c.keys() == {"id", "status"}
                and type(c["id"]) is str and c["status"] == "passed"
                for c in receipt["cases"]
            )
            and sorted(c["id"] for c in receipt["cases"]) == sorted(part["cases"]),
            "unexpected Grid receipt",
        )

    def finish(self, slot, receipt, took):
        k, _, _ = self.running[slot]
        elapsed = took - self.workers[slot].overhead_ms
        self.ratios[slot].append(min(4, max(0.4, elapsed / self.costs[slot][k])))
        self.receipts[k] = receipt
        del self.running[slot]
        self.idle.add(slot)


def dispatch(grid, work, count, workers, *, on_demand=False):
    """Run each shard once. Raise on any uncertain launch, result, or cleanup."""
    return Schedule(grid, work, count, workers).run(on_demand=on_demand)


def _run(schedule):
    grid, work = schedule.grid, schedule.work
    count, workers = schedule.count, schedule.workers
    started = time.monotonic_ns()
    inboxes = [Queue() for _ in workers]
    updates = Queue()
    cancelled = Event()

    def elapsed():
        return (time.monotonic_ns() - started) // 1_000_000

    def worker(i):
        if cancelled.is_set():
            return
        connected = False
        stopped = False

        def consume(execute):
            while (part := inboxes[i].get()) is not None:
                if cancelled.is_set():
                    break
                start = elapsed()
                receipt = execute(part["shard"])
                took = elapsed() - start
                Schedule.validate(part, receipt)
                check = workers[i].available
                keep = True if check is None else check()
                require(type(keep) is bool, "expected worker availability as a boolean")
                updates.put(("finish" if keep else "retire", i, (receipt, took)))
                if not keep:
                    break

        def serve(execute):
            nonlocal connected, stopped
            require(not connected, "a worker called serve twice")
            connected = True
            updates.put(("ready", i, None))
            try:
                consume(execute)
            except BaseException:
                # A transport may take time to close before connect returns.
                cancelled.set()
                raise
            stopped = True

        try:
            workers[i].connect(serve)
            require(stopped, "a worker left before completing its assignments")
        except BaseException as error:
            if isinstance(error, Unavailable) and not connected:
                updates.put(("declined", i, None))
                return
            cancelled.set()
            updates.put(("error", i, error))
            raise

    with ThreadPoolExecutor(max_workers=len(workers)) as executor:
        tasks = []
        try:
            for i in sorted(schedule.arriving):
                tasks.append(executor.submit(worker, i))
            while schedule.pending or schedule.running or schedule.arriving:
                now = elapsed()
                proposed = schedule.propose(now)
                # A worker may have finished or failed while Grid was planning.
                # Discard a stale proposal before committing any assignments.
                try:
                    event = updates.get_nowait()
                except Empty:
                    immediate = False
                    if not cancelled.is_set():
                        for slot, shard in proposed:
                            if slot in schedule.unopened:
                                # A proposal can justify a connection. Only
                                # the ready event makes a shard assignable.
                                schedule.prepare(slot, elapsed())
                                if schedule.ready_at[slot] <= now:
                                    immediate = True
                                tasks.append(executor.submit(worker, slot))
                            else:
                                inboxes[slot].put(schedule.start(slot, shard, elapsed()))
                        require(schedule.running or schedule.arriving, "no available workers")
                        # Pending shards only leave the set. A running shard
                        # never moves, even if its worker loses the reply.
                        for slot in schedule.idle.copy():
                            if schedule.pending.keys().isdisjoint(schedule.costs[slot]):
                                schedule.idle.remove(slot)
                                inboxes[slot].put(None)
                    # A zero-delay connection can be overdue in the same
                    # clock tick. Reconsider idle and unopened alternatives
                    # once. Each slot can trigger this only when it opens.
                    deadline = now if immediate else schedule.next_change(now)
                    timeout = None if deadline is None else max(0, deadline - elapsed()) / 1000
                    try:
                        event = updates.get(timeout=timeout)
                    except Empty:
                        continue
                while True:
                    kind, slot, result = event
                    if kind == "error":
                        raise result
                    if kind in ("finish", "retire"):
                        schedule.finish(slot, *result)
                        if kind == "retire":
                            schedule.idle.remove(slot)
                    else:
                        schedule.arriving.remove(slot)
                        if kind == "ready":
                            schedule.idle.add(slot)
                    try:
                        event = updates.get_nowait()
                    except Empty:
                        break
        finally:
            cancelled.set()
            for inbox in inboxes:
                inbox.put(None)
    for task in tasks:
        task.result()
    report = {"work": work, "receipts": [schedule.receipts[k] for k in sorted(schedule.receipts)]}
    subprocess.run(
        [grid, "verify", str(count)],
        input=encode(report),
        stdout=subprocess.DEVNULL,
        check=True,
    )
    return report


def main(args):
    if len(args) < 5 or args[3] != "--":
        raise SystemExit("use dispatch.py GRID SLOTS SHARDS -- COMMAND [ARG...]")
    grid, slots, count, _, *command = args
    slots, count = int(slots), int(count)
    require(1 <= slots <= count <= 64, "choose 1 to 64 shards and no more slots than shards")
    raw = sys.stdin.buffer.read(2 * 1024**2 + 1)
    require(len(raw) <= 2 * 1024**2, "inventory exceeds 2 MiB")
    work = json.loads(raw, object_pairs_hook=unique_fields)

    def execute(k):
        return grid_json(grid, ["shard", str(count), str(k), "--", *command], work)

    # Only the caller chooses the executable, driver, and number of slots.
    local = Worker(lambda serve: serve(execute))
    report = dispatch(grid, work, count, [local] * slots)
    print(json.dumps(report, separators=(",", ":")))


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except subprocess.CalledProcessError as error:
        raise SystemExit(f"Grid exited with status {error.returncode}.") from error
    except (ValueError, KeyError, TypeError, OSError, RecursionError) as error:
        raise SystemExit(f"Dispatch failed. {error}") from error
