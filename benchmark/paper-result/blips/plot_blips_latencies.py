"""Plot sampled end-to-end latency around a Blips partition."""

import argparse
import csv
import math
import re
from collections import defaultdict
from pathlib import Path
from statistics import mean


def load_latency_bins(path, bin_seconds):
    bins = defaultdict(list)
    with path.open(newline='') as source:
        for line_number, row in enumerate(csv.reader(source), start=1):
            if not row:
                continue
            try:
                sent, committed, latency = map(float, row)
                if not all(map(math.isfinite, (sent, committed, latency))):
                    raise ValueError
            except ValueError:
                raise ValueError(f'{path}:{line_number}: expected three finite numbers') from None
            bins[math.floor(sent / bin_seconds)].append(latency)
    if not bins:
        raise ValueError(f'{path}: no committed transaction samples')

    times, latencies = [], []
    previous_bin = None
    for index, samples in sorted(bins.items()):
        if previous_bin is not None and index > previous_bin + 1:
            times.append((previous_bin + 1.5) * bin_seconds)
            latencies.append(math.nan)
        times.append((index + 0.5) * bin_seconds)
        latencies.append(mean(samples) * 1_000)
        previous_bin = index
    return times, latencies


ROOT = Path(__file__).resolve().parent
BASELINES = {
    'autobahn': ('Autobahn', 'tab:blue'),
    'bullshark': ('Bullshark', 'tab:orange'),
    'sailfish': ('Sailfish', 'tab:purple'),
    'tusk': ('Tusk', 'tab:brown'),
}
MODES = {'async': 'tab:green', 'partial_sync': 'tab:red'}
# Only the archived ten-node traces need numeric filename aliases.
ARCHIVE = {'on': 'k1', 'off': 'k10'}


def nested_label(mode, disabled):
    details = [mode.replace('_', ' ')] if mode in MODES else []
    if disabled:
        details.append('nesting disable')
    return f"NestedDAG ({', '.join(details)})" if details else 'NestedDAG'


def series_info(path):
    folder = path.parent.name
    if folder in BASELINES and path.name == 'latencies.txt':
        return (*BASELINES[folder], None)
    match = re.fullmatch(
        r'(?:(async|partial_sync)-)?latencies-(?:nesting-(on|off|true|false)|(k1|k10))',
        path.stem,
    )
    if match:
        mode, state, old = match.groups()
        if not mode and folder.startswith('nesteddag_'):
            mode = folder[len('nesteddag_'):]
        state = 'on' if state in ('on', 'true') or old == ARCHIVE['on'] else 'off'
        return nested_label(mode, state == 'off'), MODES.get(mode), state
    if path.name == 'latencies.txt' and folder == 'benchmark':
        return path.parent.parent.name, None, None
    if re.search(r'(?i)(?:^|[-_, ])(?:eager|k[= -]?\d+)', path.stem):
        raise ValueError(f'{path}: use a latency filename ending in -nesting-on or -nesting-off')
    return path.stem, None, None


def series_name(path):
    return series_info(path)[0]


def default_inputs():
    paths = [ROOT / folder / 'latencies.txt' for folder in BASELINES]
    for state, old in ARCHIVE.items():
        for mode in MODES:
            folder = ROOT / f'nesteddag_{mode}'
            filename = f'{mode}-latencies-nesting-{state}.txt'
            candidates = (folder / filename, folder / f'latencies-nesting-{state}.txt', ROOT / filename)
            paths.append(next((p for p in candidates if p.is_file()), folder / f'latencies-{old}.txt'))
    return paths


def plot_latencies(series, output, args):
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(10, 5.2), constrained_layout=True)
    if args.around is None:
        ax.set_xlim(45, 65)
    if args.partition is not None:
        start, end = args.partition
        if args.around is not None:
            start, end = 0.0, end - start
            ax.set_xlim(-args.around, end + args.around)
        ax.axvspan(start, end, color='#e9b44c', alpha=0.23, label='Partition window')
        for boundary in (start, end):
            ax.axvline(boundary, color='#aa741a', linestyle='--', linewidth=1)
    for path, (name, times, latencies) in series.items():
        _, color, state = series_info(path)
        disabled = state == 'off'
        ax.plot(times, latencies, label=name, color=color, linewidth=1.3,
                linestyle='--' if disabled else '-', marker='s' if disabled else 'o',
                markersize=5 if disabled else 3, fillstyle='none' if disabled else 'full')
    ax.set(xlabel=f'Request start time (s, {args.bin_seconds:g} s bins)', ylabel='Latency (ms)')
    ax.grid(axis='y', alpha=0.25)
    ax.legend(loc='lower center', bbox_to_anchor=(0.5, 1.02), ncol=2, fontsize=9)
    try:
        fig.savefig(output, dpi=180, bbox_inches='tight')
    finally:
        plt.close(fig)
    print(f'Saved {output}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('inputs', type=Path, nargs='*',
                        help='Plot these files together instead of generating both default comparisons')
    parser.add_argument(
        '--partition', type=float, nargs=2, metavar=('START', 'END'),
        help='Optional partition window in the plotted time origin; omit if unknown',
    )
    parser.add_argument(
        '--primary-offset', action='append', default=[], metavar='SERIES=SECONDS',
        help='Shift a series from client-relative to primary-relative time; repeat per series',
    )
    parser.add_argument('--around', type=float, metavar='SECONDS',
                        help='Show only this many seconds before and after --partition, with its start at zero')
    parser.add_argument('--bin-seconds', type=float, default=1.0, help='Bin width in seconds (default: 1)')
    parser.add_argument('-o', '--output', type=Path, default=ROOT / 'blips-latency-change.png',
                        help='Output for the protocol comparison or a custom plot')
    parser.add_argument('--nested-output', type=Path,
                        help='NestedDAG comparison (default: nesteddag-latency-comparison.png beside --output)')
    parser.set_defaults(partition=(50, 55), around=None)
    args = parser.parse_args()
    inputs = args.inputs or default_inputs()
    if args.inputs and args.nested_output:
        parser.error('--nested-output is only available with the default inputs')
    if not args.inputs:
        nested_output = args.nested_output or args.output.with_name('nesteddag-latency-comparison.png')
        if args.output.resolve() == nested_output.resolve():
            parser.error('--output and --nested-output must be different files')

    offsets = {}
    for entry in args.primary_offset:
        try:
            name, value = entry.rsplit('=', 1)
            legacy = re.fullmatch(
                r'NestedDAG \((async|partial[- ]sync)(?:, (k=1|k=10|nesting disabled?))?\)'
                r'(?:, Nesting (on|off))?', name,
            )
            if legacy:
                mode = re.sub('[- ]', '_', legacy[1])
                disabled = legacy[2] not in (None, 'k=1') or legacy[3] == 'off'
                name = nested_label(mode, disabled)
            offset = float(value)
            if not name or not math.isfinite(offset) or name in offsets:
                raise ValueError
        except ValueError:
            parser.error(f'invalid --primary-offset {entry!r}; expected a unique SERIES=SECONDS')
        offsets[name] = offset

    if args.partition is not None:
        start, end = args.partition
        if not all(map(math.isfinite, (start, end))) or start >= end:
            parser.error('--partition requires finite times with START < END')
    if args.around is not None:
        if args.partition is None or not math.isfinite(args.around) or args.around < 0:
            parser.error('--around requires --partition and finite nonnegative seconds')
    if not math.isfinite(args.bin_seconds) or args.bin_seconds <= 0:
        parser.error('--bin-seconds must be finite and positive')
    try:
        if args.around is not None and offsets and set(offsets) != {series_name(p) for p in inputs}:
            parser.error('when using offsets with --around, specify one for every input series')
        series = {}
        for path in inputs:
            name = series_name(path)
            times, latencies = load_latency_bins(path, args.bin_seconds)
            shift = offsets.get(name, 0.0)
            if args.around is not None:
                points = [(t + shift - start, y) for t, y in zip(times, latencies)
                          if start - args.around <= t + shift <= end + args.around]
                if not any(math.isfinite(y) for _, y in points):
                    raise ValueError(f'{path}: no latency bins within the requested window')
                times, latencies = zip(*points)
            else:
                times = [t + shift for t in times]
            series[path] = (name, times, latencies)
    except (OSError, ValueError) as error:
        parser.error(str(error))

    try:
        import matplotlib
    except ImportError:
        parser.error('matplotlib is required. Install it with python3 -m pip install matplotlib')
    matplotlib.use('Agg')
    try:
        if args.inputs:
            plot_latencies(series, args.output, args)
        else:
            protocols = {p: data for p, data in series.items() if series_info(p)[2] != 'off'}
            nested = {p: data for p, data in series.items() if series_info(p)[2] is not None}
            plot_latencies(protocols, args.output, args)
            plot_latencies(nested, nested_output, args)
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == '__main__':
    main()
