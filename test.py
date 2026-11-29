from dataclasses import replace
from main import Config, simulate

base = Config(max_cycles=400, window=4, error=0, prop=1.0, timeout=8, seed=9)
for mode in ('scheduled', 'aloha'):
    r = simulate(replace(base, mode=mode))
    m = r.metrics
    assert m['link1_errors'] == m['link2_errors'] == 0
    assert m['link1_retransmissions'] == m['link2_retransmissions'] == 0
    assert m['shared_efficiency'] <= m['forward_busy_fraction'] + 1e-8
    if mode == 'scheduled':
        assert m['collision_minislots'] == 0
    else:
        assert m['collision_minislots'] > 0

for mode in ('scheduled', 'aloha'):
    r = simulate(replace(base, mode=mode, error=.22, frames=20, max_cycles=2000))
    m = r.metrics
    assert m['completed'] == 1
    assert m['link1_delivered'] == m['link2_delivered'] == 20
    assert m['link1_acked'] == m['link2_acked'] == 20
    assert m['link1_tx'] >= 20 and m['link2_tx'] >= 20
    assert m['observed_time'] > 0

for mode in ('scheduled', 'aloha'):
    r = simulate(replace(base, mode=mode, window=1, frames=5, max_cycles=500))
    assert r.metrics['completed'] == 1
    assert r.metrics['link1_acked'] == r.metrics['link2_acked'] == 5
print('All Lab 5 simulator checks passed.')
