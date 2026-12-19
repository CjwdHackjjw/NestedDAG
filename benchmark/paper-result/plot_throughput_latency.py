"""Plot throughput and latency, keeping NestedDAG proposal settings separate."""
import argparse
import re
from collections import defaultdict
from pathlib import Path
from statistics import mean, stdev

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

ROOT = Path(__file__).resolve().parent
SERIES = {
    'nesteddag-async': ('NestedDAG (async)', 'o'),
    'nesteddag-partial_sync': ('NestedDAG (partial sync)', 'v'),
    'autobahn': ('Autobahn', 'p'),
    'bullshark': ('Bullshark', 'D'),
    'sailfish': ('Sailfish', 'P'),
    'tusk': ('Tusk', '^'),
}
COLORS = {
    'nesteddag-async': 'tab:blue',
    'nesteddag-partial_sync': 'tab:orange',
    'autobahn': 'tab:red',
    'bullshark': 'tab:purple',
    'sailfish': 'tab:brown',
    'tusk': 'tab:pink',
}


def metric(summary, field, path):
    match = re.search(rf'^\s*{field}: ([\d,]+)\b', summary, re.MULTILINE)
    if not match:
        raise ValueError(f'{path}: missing {field}')
    return int(match[1].replace(',', ''))


def nesting_state(summary, path, nodes):
    # Each appended summary can describe a different run. Prefer its own metadata.
    match = re.search(r'^\s*Nesting(?:[ _]proposal)?:\s*(on|off|true|false)\b', summary, re.I | re.M)
    if not match:
        match = re.search(r'-nesting-(on|off|true|false)(?:-|$)', path.stem, re.I)
    if match:
        return 'on' if match[1].lower() in ('on', 'true') else 'off'

    # The archived zero setting used f+1, not the current enabled threshold.
    old = re.search(r'-k(\d+)(?:-|$)', path.stem)
    if old:
        threshold = int(old[1])
        if threshold == 1:
            return 'on'
        if threshold == nodes:
            return 'off'
        if threshold == 0:
            return 'on (legacy)'
    raise ValueError(f'{path}: cannot determine nesting; add Nesting proposal: on/off to the summary')


def load_points(directory, nodes):
    groups = defaultdict(lambda: defaultdict(list))
    for path in sorted(directory.glob('bench-*.txt')):
        summaries = path.read_text().split('SUMMARY:')[1:]
        if not summaries:
            raise ValueError(f'{path}: no benchmark summary')
        for summary in summaries:
            if metric(summary, 'Committee size', path) != nodes:
                continue
            rate = metric(summary, 'Input rate', path)
            tps = metric(summary, 'End-to-end TPS', path)
            latency = metric(summary, 'End-to-end latency', path) / 1000
            if tps == 0:
                print(f'Skipped zero-throughput run: {directory.name}, {nodes} nodes, {rate} tx/s')
                continue
            state = nesting_state(summary, path, nodes) if directory.name.startswith('nesteddag-') else None
            groups[state][rate].append((tps, latency))
    if not groups:
        raise ValueError(f'{directory}: no nonzero throughput results for {nodes} nodes')
    for state, rates in groups.items():
        points = []
        for rate in sorted(rates):
            throughputs, delays = zip(*rates[rate])
            points.append((mean(throughputs), mean(delays), stdev(delays) if len(delays) > 1 else 0))
        yield state, tuple(zip(*points))


def selected_protocols(defaults):
    parser = argparse.ArgumentParser()
    parser.add_argument('--protocols', nargs='+', choices=list(SERIES), default=defaults)
    return parser.parse_args().protocols


def draw_series(ax, directory, protocol, nodes, linestyle):
    label, marker = SERIES[protocol]
    color = COLORS[protocol]
    for _, (x, y, err) in load_points(directory / protocol, nodes):
        ax.errorbar(x, y, yerr=err, marker=marker, linestyle=linestyle, color=color,
                    linewidth=1.6, markersize=5, elinewidth=1, capsize=2.5, label=label)
        label = '_nolegend_'


def save_plot(fig, ax, name, handles=None, *, xlim=(0, None), ylim=(0, None)):
    ax.set(
        xlim=xlim,
        ylim=ylim,
        xlabel='End-to-end throughput (tx/s)',
        ylabel='End-to-end latency (s)',
    )
    ax.xaxis.set_major_formatter(
        FuncFormatter(lambda x, _: f'{x / 1000:g}k' if x >= 1000 else f'{x:g}')
    )
    ax.grid(axis='both', color='#d9d9d9', linewidth=0.65)
    ax.set_axisbelow(True)
    for spine in ax.spines.values():
        spine.set_visible(True)
    ax.tick_params(direction='out', length=3.5, width=0.8)
    ax.legend(
        handles=handles, loc='lower center', bbox_to_anchor=(0.5, 1.02), ncol=3,
        frameon=True, fancybox=False, framealpha=1, edgecolor='#666666', facecolor='white',
        handlelength=2.2, columnspacing=1.4, fontsize=9,
    )
    for extension in ('png', 'pdf'):
        output = ROOT / f'{name}-throughput-latency.{extension}'
        fig.savefig(output, dpi=200, bbox_inches='tight')
        print(output)
    plt.close(fig)


if __name__ == '__main__':
    from plot_fault import plot_fault
    from plot_robustness import plot_robustness
    protocols = selected_protocols(list(SERIES))
    plot_fault(protocols)
    plot_robustness(protocols)
