"""Plot the measured delay distribution from a filtered exchange CSV."""

import sys
from array import array
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.patches import Patch
from matplotlib.ticker import FixedLocator, FuncFormatter, LogLocator, NullLocator


source = Path(sys.argv[1])
output = Path(sys.argv[2])
exchange_ns = array("Q")

with source.open("r", encoding="utf-8-sig", newline="") as csv_file:
    header = csv_file.readline().strip().split(";")
    exchange_column = header.index("exchange_ns")
    for line in csv_file:
        value = line.split(";", exchange_column + 1)[exchange_column]
        if value:
            exchange_ns.append(int(value))

values_us = np.frombuffer(exchange_ns, dtype=np.uint64) / 1000.0
if values_us.size == 0:
    raise SystemExit("The CSV contains no complete exchange measurements")

main_edges = np.arange(100, 200, 1)
tail_edges = np.arange(200, 251, 5)
main_counts, _ = np.histogram(values_us[values_us < 200], bins=main_edges)
tail_counts, _ = np.histogram(values_us[values_us >= 200], bins=tail_edges)
tail_total = int(np.count_nonzero(values_us >= 200))

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11})
fig, (main_ax, tail_ax) = plt.subplots(
    1,
    2,
    figsize=(16, 8.5),
    gridspec_kw={"width_ratios": [5.4, 1.4], "wspace": 0.12},
)
fig.subplots_adjust(top=0.81, bottom=0.13, left=0.08, right=0.94)

blue ="#3e55b5"
orange = "#dd8652"
red = "#b44b53"

main_ax.bar(
    main_edges[:-1],
    main_counts,
    width=0.95,
    align="edge",
    color=blue,
    edgecolor="white",
    linewidth=0.2,
)
main_ax.set_xlim(100, 200)
main_ax.set_ylim(0.8, max(main_counts) * 2.0)
main_ax.set_yscale("log")
main_ax.set_xlabel("Задержка кругового обмена, мкс — детальный вид")
main_ax.set_ylabel("Количество раундов (логарифмическая шкала)")
main_ax.axvline(200, color=red, linestyle="--", linewidth=1.6)
main_ax.text(
    198.2,
    0.57,
    "Порог 200 мкс",
    transform=main_ax.get_xaxis_transform(),
    ha="right",
    color=red,
)

tail_ax.bar(
    tail_edges[:-1],
    tail_counts,
    width=4.5,
    align="edge",
    color=orange,
    edgecolor="white",
    linewidth=0.8,
)
tail_ax.set_xlim(200, 250)
tail_ax.set_ylim(0.5, 3)
tail_ax.set_yscale("log")
tail_ax.yaxis.set_major_locator(FixedLocator([1, 2]))
tail_ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:.0f}"))
tail_ax.yaxis.set_minor_locator(NullLocator())
tail_ax.yaxis.tick_right()
tail_ax.yaxis.set_label_position("right")
tail_ax.set_ylabel("Количество раундов (шкала хвоста)")
tail_ax.set_xlabel("Задержка, мкс — хвост распределения")
for left, count in zip(tail_edges[:-1], tail_counts):
    if count:
        tail_ax.text(left + 2.25, count * 1.14, str(count), ha="center", color="#a4542c")

for axis in (main_ax, tail_ax):
    axis.grid(axis="y", which="major", color="#d9dce4", linewidth=0.8)
    axis.set_axisbelow(True)
    axis.spines["top"].set_visible(False)

main_ax.yaxis.set_major_locator(LogLocator(base=10))
main_ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:,.0f}".replace(",", " ")))
main_ax.spines["right"].set_visible(False)
tail_ax.spines["left"].set_visible(False)

for axis, x in ((main_ax, 1), (tail_ax, 0)):
    for y in (0, 1):
        axis.plot(
            (x - 0.01, x + 0.01),
            (y - 0.018, y + 0.018),
            transform=axis.transAxes,
            color="#333333",
            clip_on=False,
            linewidth=1.3,
        )

fig.suptitle("Гистограмма задержки кругового обмена (log Y)", fontsize=20, y=0.97)
fig.text(
    0.5,
    0.918,
    f"без первых 5% · N = {values_us.size:,} · "
    f"колокол - детальный вид, хвост - логарифмическая шкала X".replace(",", " "),
    ha="center",
    fontsize=11,
    color="#555555",
)

summary = (
    f"Минимум                 {values_us.min():.3f} мкс\n"
    f"Среднее                 {values_us.mean():.3f} мкс\n"
    f"Медиана                 {np.median(values_us):.3f} мкс\n"
    f"99-й процентиль         {np.percentile(values_us, 99):.3f} мкс\n"
    f"Максимум                {values_us.max():.3f} мкс\n"
    f"От 200 мкс              {tail_total} раунда"
)
main_ax.text(
    0.53,
    0.96,
    summary,
    transform=main_ax.transAxes,
    ha="left",
    va="top",
    fontsize=10,
    family="DejaVu Sans Mono",
    bbox={"facecolor": "white", "edgecolor": "#bec4d0", "boxstyle": "round,pad=0.7", "alpha": 0.96},
)
fig.legend(
    handles=[Patch(color=blue, label="Менее 200 мкс"), Patch(color=orange, label="От 200 мкс")],
    loc="upper right",
    bbox_to_anchor=(0.95, 0.89),
    frameon=True,
)

fig.savefig(output, dpi=180, facecolor="white")
print(f"{output}: N={values_us.size}, outliers={tail_total}, max_us={values_us.max():.3f}")
