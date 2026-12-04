"""Plot cumulative S3 GETs at completed tracking responses during a failed SDK search."""
import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator, MultipleLocator


HERE = Path(__file__).resolve().parent


def plot(report, output):
    if not report["stock_delay"]:
        raise ValueError("Use a receipt from python -m bench.reads.sdk_retry_study --stock-delay")
    case, = report["cases"]
    if (case["state"], case["operation"]) != ("persistent", "search_full"):
        raise ValueError("Expected a persistent failure in a search with spans")

    minutes = [0.0]
    gets = [0]
    for response in case["wire"]:
        minutes.append(response["finished_ns"] / 60_000_000_000)
        gets.append(gets[-1] + len(response["s3_get_ids"]))
    if minutes != sorted(minutes) or gets[-1] != case["s3_gets"] or not gets[-1]:
        raise ValueError("Response times or S3 GET counts disagree with the receipt")

    fig, ax = plt.subplots(figsize=(7.6, 4.2), layout="constrained")
    ax.set_title(f"Archive reads during a failed {report['traces']}-trace search", loc="left",
                 fontsize=17, weight="bold", color="#172f40", pad=12)
    ax.step(minutes, gets, where="post", color="#355e80", linewidth=1.8)
    ax.scatter(minutes[1:], gets[1:], color="#355e80", s=30, zorder=3)
    ax.set_xlabel("Elapsed time at tracking response completion (minutes)", labelpad=9)
    ax.set_ylabel("Cumulative S3 GETs", labelpad=8)
    ax.yaxis.set_major_locator(MultipleLocator(report["traces"]))
    ax.xaxis.set_major_locator(MaxNLocator(nbins=6, integer=True))
    ax.margins(x=.025, y=.06)
    ax.grid(axis="y", color="#dce4e8", linewidth=.8)
    ax.set_axisbelow(True)
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, colors="#485d6a", labelsize=10, pad=5)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE / "sdk-retries-stock-delay.json")
    parser.add_argument("--output", type=Path, default=HERE / "sdk-retries.png")
    args = parser.parse_args()
    plot(json.loads(args.input.read_text()), args.output)
