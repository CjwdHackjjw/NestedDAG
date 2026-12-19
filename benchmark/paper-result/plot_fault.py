"""Plot the 10-node fault experiment."""
from plot_throughput_latency import ROOT, SERIES, draw_series, plt, save_plot, selected_protocols

PROTOCOLS = list(SERIES)

X_LIMITS = (1000, None)  # tx/s
Y_LIMITS = (0, 15)  # seconds


def plot_fault(protocols):
    fig, ax = plt.subplots(figsize=(7.2, 4.8), constrained_layout=True)
    for protocol in protocols:
        draw_series(ax, ROOT / 'fault', protocol, 10, '-')
    save_plot(fig, ax, 'fault', xlim=X_LIMITS, ylim=Y_LIMITS)


if __name__ == '__main__':
    plot_fault(selected_protocols(PROTOCOLS))
