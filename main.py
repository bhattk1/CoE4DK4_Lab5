from __future__ import annotations
import argparse
import csv
import heapq
import math
import random
import statistics
from dataclasses import dataclass, field, replace
from pathlib import Path

@dataclass(frozen=True)
class Config:
    mode: str = 'aloha'          # 'scheduled' or 'aloha'
    window: int = 8             # SR sender window size, W=1 is stop-and-wait
    error: float = 0.08         # independent forward DATA error probability
    timeout: float = 8.0        # measured from end of frame transmission
    prop: float = 1.0           # one-way propagation, in units of D
    data_time: float = 1.0
    minis: int = 2              # reservation minislots/cycle
    mini_time: float = 0.05
    slots: int = 1              # shared forward data slots/cycle
    retry_max: int = 2          # collision denial backoff: U{1,...,retry_max} cycles
    max_cycles: int = 5000      # fixed-horizon saturation runs
    frames: int = 0            # 0 -> infinite saturated queue; >0 finite frames/link
    seed: int = 2026
    trace_limit: int = 0

@dataclass
class Frame:
    seq: int
    sent: int = 0
    last_tx_end: float = -1.0
    deadline: float = math.inf
    needs_retx: bool = False
    acked: bool = False

@dataclass
class Link:
    base: int = 0
    next_seq: int = 0
    frames: dict[int, Frame] = field(default_factory=dict)
    received: set[int] = field(default_factory=set)
    delivered: int = 0
    acked_count: int = 0
    transmissions: int = 0
    errors: int = 0
    retries: int = 0
    access_delay: float = 0.0
    access_count: int = 0
    eligible_since: float | None = None
    next_retry_cycle: int = 0

@dataclass
class Result:
    metrics: dict
    trace: list[str]


def simulate(cfg: Config) -> Result:
    if cfg.mode not in ('scheduled', 'aloha'):
        raise ValueError('mode must be scheduled or aloha')
    if cfg.window < 1 or cfg.minis < 2 or cfg.slots < 1:
        raise ValueError('window>=1, minis>=2 and slots>=1 required')
    if cfg.retry_max < 1 or not (0 <= cfg.error <= 1) or cfg.timeout <= 0:
        raise ValueError('invalid error probability, timeout or backoff')
    if cfg.prop < 0 or cfg.data_time <= 0 or cfg.mini_time < 0:
        raise ValueError('invalid propagation/slot timing')
    if cfg.frames < 0 or cfg.max_cycles < 1:
        raise ValueError('invalid run length')
    rng = random.Random(cfg.seed)
    links = [Link(), Link()]
    # event tuple: (time, insertion_order, kind, link, seq, was_good)
    events = []
    serial = 0
    collision_count = 0
    denied_grants = 0
    requests = 0
    grants = 0
    forward_busy = 0.0
    last_ack_time = 0.0
    trace = []
    cycle_duration = cfg.minis * cfg.mini_time + cfg.slots * cfg.data_time

    def log(t: float, message: str):
        if len(trace) < cfg.trace_limit:
            trace.append(f'{t:10.4f}  {message}')

    def add_event(time, kind, owner, seq, good=True):
        nonlocal serial
        serial += 1
        heapq.heappush(events, (time, serial, kind, owner, seq, good))

    def drain_events(now: float):
        nonlocal last_ack_time
        while events and events[0][0] <= now + 1e-10:
            t, _, kind, owner, seq, good = heapq.heappop(events)
            lnk = links[owner]
            f = lnk.frames.get(seq)
            if kind == 'rx':
                if good and seq not in lnk.received:
                    lnk.received.add(seq)
                    lnk.delivered += 1
                    log(t, f'L{owner+1} RX accepted frame {seq}')
                elif not good:
                    log(t, f'L{owner+1} RX corrupted frame {seq}; no ACK')
                else:
                    log(t, f'L{owner+1} RX duplicate frame {seq}; ACK repeated')
            elif kind == 'ack':
                # Duplicate ACKs do not re-count unique sender completions.
                if f is not None and not f.acked:
                    f.acked = True
                    f.needs_retx = False
                    f.deadline = math.inf
                    lnk.acked_count += 1
                    last_ack_time = max(last_ack_time, t)
                    log(t, f'L{owner+1} ACK frame {seq}')
                    while lnk.base in lnk.frames and lnk.frames[lnk.base].acked:
                        del lnk.frames[lnk.base]
                        lnk.base += 1
                else:
                    log(t, f'L{owner+1} duplicate ACK {seq}')

    def candidate(lnk: Link, now: float):
        # SR retransmission priority, oldest timed-out outstanding frame first.
        for seq in range(lnk.base, lnk.next_seq):
            f = lnk.frames.get(seq)
            if f is not None and not f.acked and f.sent > 0 and not f.needs_retx and f.deadline <= now + 1e-10:
                f.needs_retx = True
                f.deadline = math.inf  # timer stays disarmed while waiting for MAC
                log(now, f'TIMEOUT seq={seq}; retransmission queued')
        retries = [f for f in lnk.frames.values() if not f.acked and f.needs_retx]
        if retries:
            return min(retries, key=lambda f: f.seq)
        if lnk.next_seq < lnk.base + cfg.window and (cfg.frames == 0 or lnk.next_seq < cfg.frames):
            return lnk.frames.setdefault(lnk.next_seq, Frame(lnk.next_seq))
        return None

    finished = False
    end_time = 0.0
    executed_cycles = 0
    for cycle in range(cfg.max_cycles):
        start = cycle * cycle_duration
        executed_cycles = cycle + 1
        drain_events(start)
        # Finite transfer finishes when both senders have ACKed every frame.
        if cfg.frames and all(l.acked_count == cfg.frames for l in links):
            finished = True
            end_time = last_ack_time
            executed_cycles = cycle
            break

        choices = [candidate(l, start) for l in links]
        for owner, (l, f) in enumerate(zip(links, choices)):
            if f is not None and l.eligible_since is None:
                l.eligible_since = start

        requested = {}
        for owner, (l, f) in enumerate(zip(links, choices)):
            if f is None or cycle < l.next_retry_cycle:
                continue
            if cfg.mode == 'scheduled':
                # Collision-free odd/even allocation (0-based minislots 0 and 1).
                mini = owner
            else:
                mini = rng.randrange(cfg.minis)
            requested.setdefault(mini, []).append(owner)
            requests += 1
            log(start + mini * cfg.mini_time, f'L{owner+1} RESERVE minislot={mini+1} seq={f.seq}')

        success = []
        for mini in sorted(requested):
            owners = requested[mini]
            if len(owners) > 1:
                collision_count += 1
                log(start + (mini + 1) * cfg.mini_time, f'COLLISION minislot={mini+1} owners={owners}')
                for owner in owners:
                    links[owner].next_retry_cycle = cycle + rng.randint(1, cfg.retry_max)
            else:
                success.append(owners[0])
        # Capacity <= slots. A denied grant expires; sender must reserve again.
        # Rotate tie-breaker to prevent systematic starvation in scheduled case.
        success.sort(key=lambda owner: ((owner - (cycle % 2)) % 2))
        winners = success[:cfg.slots]
        denied_grants += len(success) - len(winners)
        for owner in success[cfg.slots:]:
            log(start + cfg.minis * cfg.mini_time, f'L{owner+1} grant denied: data slots full')
        for slot, owner in enumerate(winners):
            l = links[owner]
            f = choices[owner]
            assert f is not None
            if f.sent == 0:
                assert f.seq == l.next_seq
                l.next_seq += 1
            else:
                l.retries += 1
            f.sent += 1
            f.needs_retx = False
            grants += 1
            l.transmissions += 1
            tx_begin = start + cfg.minis * cfg.mini_time + slot * cfg.data_time
            tx_end = tx_begin + cfg.data_time
            f.last_tx_end = tx_end
            f.deadline = tx_end + cfg.timeout
            forward_busy += cfg.data_time
            if l.eligible_since is not None:
                l.access_delay += tx_begin - l.eligible_since
                l.access_count += 1
            l.eligible_since = None
            good = rng.random() >= cfg.error
            if not good:
                l.errors += 1
            add_event(tx_end + cfg.prop, 'rx', owner, f.seq, good)
            if good:
                add_event(tx_end + 2 * cfg.prop, 'ack', owner, f.seq)
            log(tx_begin, f'L{owner+1} TX seq={f.seq} attempt={f.sent} data_slot={slot+1} good={int(good)}')
        end_time = (cycle + 1) * cycle_duration
        # Process all physically occurring receive/ACK events within the horizon.
        drain_events(end_time)
        if cfg.frames and all(l.acked_count == cfg.frames for l in links):
            finished = True
            # Last ACK time computed independently of cycle boundary.
            end_time = last_ack_time
            break
    # For finite runs, ACK completion time is the actual last ACK arrival,
    # not the next MAC boundary. Capture it via observation in the event pump.
    if not finished:
        drain_events(end_time)
    if cfg.frames and not finished:
        log(end_time, 'WARNING: finite transfer did not complete within max_cycles')
    T = end_time
    metrics = {
        'mode': cfg.mode, 'window': cfg.window, 'error': cfg.error,
        'timeout': cfg.timeout, 'prop': cfg.prop, 'minis': cfg.minis,
        'mini_time': cfg.mini_time, 'slots': cfg.slots, 'retry_max': cfg.retry_max,
        'max_cycles': cfg.max_cycles, 'frames_per_link': cfg.frames,
        'seed': cfg.seed, 'observed_time': T, 'cycles': executed_cycles,
        'completed': int(finished) if cfg.frames else 1,
        'collision_minislots': collision_count, 'reservation_requests': requests,
        'successful_data_grants': grants, 'denied_grants': denied_grants,
        'forward_busy_fraction': forward_busy / T if T else 0.0,
        'mean_access_delay': sum(l.access_delay for l in links) / max(1, sum(l.access_count for l in links)),
    }
    for i, l in enumerate(links, 1):
        metrics.update({f'link{i}_delivered': l.delivered,
                        f'link{i}_acked': l.acked_count,
                        f'link{i}_tx': l.transmissions,
                        f'link{i}_retransmissions': l.retries,
                        f'link{i}_errors': l.errors,
                        f'link{i}_throughput': l.delivered * cfg.data_time / T if T else 0.0,
                        f'link{i}_mean_access_delay': l.access_delay / l.access_count if l.access_count else 0.0})
    metrics['shared_efficiency'] = metrics['link1_throughput'] + metrics['link2_throughput']
    assert metrics['shared_efficiency'] <= metrics['forward_busy_fraction'] + 1e-8, 'efficiency exceeds transmitted data time'
    assert all(l.delivered <= l.transmissions for l in links)
    assert collision_count == 0 if cfg.mode == 'scheduled' else True
    return Result(metrics, trace)


def run_suite(outdir: Path, experiments: list[str], runs: int, max_cycles: int) -> None:
    outdir.mkdir(parents=True, exist_ok=True)
    base = Config(max_cycles=max_cycles)
    # Each sweep varies one factor against a specified baseline.
    specs = {
        'timeout': [(mode, timeout, replace(base, mode=mode, timeout=timeout))
                    for mode in ('scheduled', 'aloha') for timeout in (2, 3, 4, 5, 6, 8, 12, 16, 24, 32)],
        'error': [(mode, p, replace(base, mode=mode, error=p))
                  for mode in ('scheduled', 'aloha') for p in (0, .02, .05, .10, .15, .20, .30)],
        'window': [(mode, w, replace(base, mode=mode, window=w))
                   for mode in ('scheduled', 'aloha') for w in (1, 2, 4, 8, 12, 16, 24)],
        'capacity': [(f'{mode},slots={slots}', slots, replace(base, mode=mode, slots=slots))
                     for mode in ('scheduled', 'aloha') for slots in (1, 2)],
        'finite': [(mode, n, replace(base, mode=mode, frames=n))
                   for mode in ('scheduled', 'aloha') for n in (25, 50, 100, 200)],
    }
    for experiment in experiments:
        raw = []
        for label, x, conf in specs[experiment]:
            for trial in range(runs):
                r = simulate(replace(conf, seed=202600 + trial * 113 + (0 if conf.mode == 'scheduled' else 42)))
                raw.append({'experiment': experiment, 'curve': label, 'x': x, 'trial': trial + 1, **r.metrics})
        write_csv(outdir / f'{experiment}_raw.csv', raw)
        summary = []
        group_keys = list(dict.fromkeys((r['curve'], r['x']) for r in raw))
        quantities = ['shared_efficiency', 'link1_throughput', 'link2_throughput',
                      'mean_access_delay', 'collision_minislots', 'forward_busy_fraction',
                      'link1_retransmissions', 'link2_retransmissions', 'observed_time', 'completed']
        for curve, x in group_keys:
            selection = [r for r in raw if r['curve'] == curve and r['x'] == x]
            row = {'experiment': experiment, 'curve': curve, 'x': x, 'runs': len(selection)}
            for q in quantities:
                vals = [r[q] for r in selection]
                row[q + '_mean'] = statistics.mean(vals)
                row[q + '_sd'] = statistics.stdev(vals) if len(vals) > 1 else 0
                row[q + '_ci95'] = 1.96 * row[q + '_sd'] / math.sqrt(len(vals))
            summary.append(row)
        write_csv(outdir / f'{experiment}_mean.csv', summary)
        print(f'{experiment:9s}: wrote {len(raw)} raw runs and {len(summary)} mean rows')


def write_csv(path: Path, rows: list[dict]):
    if not rows:
        return
    with path.open('w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--all', action='store_true', help='run all five experiments')
    p.add_argument('--experiment', choices=['timeout', 'error', 'window', 'capacity', 'finite'])
    p.add_argument('--runs', type=int, default=12, help='independent replications per setting')
    p.add_argument('--cycles', type=int, default=5000, help='cycles per fixed-time replication')
    p.add_argument('--out', type=Path, default=Path('results'))
    p.add_argument('--trace', action='store_true', help='print short trace for verification')
    a = p.parse_args()
    if a.trace:
        c = Config(mode='aloha', frames=6, max_cycles=500, window=3, error=.25, seed=7, trace_limit=120)
        r = simulate(c)
        print('\n'.join(r.trace))
        for k, v in r.metrics.items():
            print(f'{k}: {v}')
    if a.all or a.experiment:
        run_suite(a.out, list(('timeout', 'error', 'window', 'capacity', 'finite')) if a.all else [a.experiment], a.runs, a.cycles)
    if not (a.trace or a.all or a.experiment):
        p.print_help()

if __name__ == '__main__':
    main()