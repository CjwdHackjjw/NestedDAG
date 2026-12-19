"""Plot robustness by protocol and committee size."""
from matplotlib.lines import Line2D
from plot_throughput_latency import ROOT, SERIES, draw_series, plt, save_plot, selected_protocols

PROTOCOLS = list(SERIES)

NODE_STYLES = {10: '-', 30: '--'}
X_LIMITS = (2000, None)  # tx/s
Y_LIMITS = (0, 16)  # seconds


def plot_robustness(protocols):
    fig, ax = plt.subplots(figsize=(7.2, 4.8), constrained_layout=True)
    for protocol in protocols:
        for nodes, style in NODE_STYLES.items():
            draw_series(ax, ROOT / 'robustness', protocol, nodes, style)
    handles, labels = ax.get_legend_handles_labels()
    legend = list(dict(zip(reversed(labels), reversed(handles))).values())[::-1]
    legend.extend(Line2D([], [], color='black', linestyle=style, label=f'{nodes} nodes')
                  for nodes, style in NODE_STYLES.items())
    save_plot(fig, ax, 'robustness', legend, xlim=X_LIMITS, ylim=Y_LIMITS)


if __name__ == '__main__':
    plot_robustness(selected_protocols(PROTOCOLS))
