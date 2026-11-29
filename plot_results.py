import argparse
import csv
from pathlib import Path
import matplotlib.pyplot as plt

AXES = {
    'timeout': ('ARQ timeout (frame transmission times, D)', 'shared_efficiency_mean', 'Shared forward-channel efficiency'),
    'error': ('Forward frame error probability', 'shared_efficiency_mean', 'Shared forward-channel efficiency'),
    'window': ('Selective Repeat sender window (frames)', 'shared_efficiency_mean', 'Shared forward-channel efficiency'),
    'capacity': ('Forward data slots per MAC cycle', 'shared_efficiency_mean', 'Shared forward-channel efficiency'),
    'finite': ('Frames per link', 'observed_time_mean', 'Transfer completion time (D)'),
}

def plot_one(data_dir, exp):
    source = data_dir / f'{exp}_mean.csv'
    if not source.exists():
        print(f'Skipping missing {source}')
        return
    with source.open(newline='') as f:
        rows = list(csv.DictReader(f))
    xlabel, ykey, ylabel = AXES[exp]
    curves = sorted(set(r['curve'] for r in rows))
    fig, ax = plt.subplots(figsize=(8, 5))
    for curve in curves:
        arr = sorted((r for r in rows if r['curve'] == curve), key=lambda r: float(r['x']))
        x = [float(r['x']) for r in arr]
        y = [float(r[ykey]) for r in arr]
        ci = [float(r[ykey.replace('_mean', '_ci95')]) for r in arr]
        ax.errorbar(x, y, yerr=ci, marker='o', capsize=3, label=curve)
    ax.set(xlabel=xlabel, ylabel=ylabel, title=f'Lab 5: {exp.capitalize()} sweep')
    ax.grid(alpha=.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(data_dir / f'{exp}.png', dpi=180)
    fig.savefig(data_dir / f'{exp}.pdf')
    plt.close(fig)

    # Supplementary chart isolates delay (except when it is itself completion-time plot).
    if exp != 'finite':
        fig, ax = plt.subplots(figsize=(8, 5))
        for curve in curves:
            arr = sorted((r for r in rows if r['curve'] == curve), key=lambda r: float(r['x']))
            ax.errorbar([float(r['x']) for r in arr],
                        [float(r['mean_access_delay_mean']) for r in arr],
                        yerr=[float(r['mean_access_delay_ci95']) for r in arr],
                        marker='o', capsize=3, label=curve)
        ax.set(xlabel=xlabel, ylabel='Mean MAC access waiting time (D)',
               title=f'Lab 5: MAC access delay vs {exp}')
        ax.grid(alpha=.3)
        ax.legend()
        fig.tight_layout()
        fig.savefig(data_dir / f'{exp}_access_delay.png', dpi=180)
        plt.close(fig)

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--data', type=Path, default=Path('results'))
    a = parser.parse_args()
    for experiment in AXES:
        plot_one(a.data, experiment)
