from pathlib import Path
from datetime import datetime

import pandas as pd
import numpy as np
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import matplotlib.dates as mdates


# Directories

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
CHARTS = RESULTS / "charts"

CHARTS.mkdir(parents=True, exist_ok=True)


# Chart settings

plt.style.use("seaborn-v0_8-whitegrid")

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 11,
    "axes.titlesize": 15,
    "axes.titleweight": "bold",
    "figure.facecolor": "white",
    "axes.spines.top": False,
    "axes.spines.right": False
})

COLORS = {
    "USD": "#2563EB",
    "EUR": "#059669",
    "CNY": "#DC2626"
}

CURRENCIES = ["USD", "EUR", "CNY"]
chart_files = []


# Loading data

batch = pd.read_json(
    RESULTS / "batch.jsonl", lines=True
)

realtime = pd.read_json(
    RESULTS / "realtime.jsonl", lines=True
)

batch["date"] = pd.to_datetime(batch["date"])
realtime["date"] = pd.to_datetime(realtime["date"])

batch = batch.sort_values("date")
realtime = realtime.sort_values("date")

summary_columns = [
    "source", "currency", "count",
    "average", "minimum", "maximum"
]

mr = pd.read_csv(
    RESULTS / "mapreduce.tsv",
    sep="\t",
    header=None,
    names=summary_columns
)

hive = pd.read_csv(
    RESULTS / "hive_summary.tsv",
    sep="\t",
    header=None,
    names=summary_columns
)

monthly = pd.read_csv(
    RESULTS / "hive_monthly.tsv",
    sep="\t",
    header=None,
    names=[
        "month", "currency", "count",
        "average", "minimum", "maximum"
    ]
)

monthly["month"] = pd.to_datetime(monthly["month"])

pig = pd.read_csv(
    RESULTS / "pig_top10.tsv",
    sep="\t",
    header=None,
    names=["currency", "date", "rate"]
)

pig["date"] = pd.to_datetime(pig["date"])

historical = (
    mr[mr["source"] == "batch"]
    .set_index("currency")
    .loc[CURRENCIES]
)

current = (
    realtime.drop_duplicates("currency", keep="last")
    .set_index("currency")
    .loc[CURRENCIES]
)


# Saving charts

def save_chart(fig, filename):
    path = CHARTS / filename
    fig.tight_layout()
    fig.savefig(path, dpi=180, bbox_inches="tight")
    plt.close(fig)
    chart_files.append(path)
    print(f"Saved: {path.name}")


# Chart 1: USD and EUR dynamics

fig, ax = plt.subplots(figsize=(12, 6))

for currency in ["USD", "EUR"]:
    data = batch[batch["currency"] == currency]

    ax.plot(
        data["date"],
        data["rate_rub"],
        label=currency,
        color=COLORS[currency],
        linewidth=2
    )

ax.set_title("Динамика курсов доллара и евро за 2025 год")
ax.set_xlabel("Дата")
ax.set_ylabel("Курс, руб.")
ax.xaxis.set_major_formatter(mdates.DateFormatter("%m.%Y"))
ax.legend()
fig.autofmt_xdate()

save_chart(fig, "01_usd_eur_dynamics.png")


# Chart 2: CNY dynamics

fig, ax = plt.subplots(figsize=(12, 6))

data = batch[batch["currency"] == "CNY"]

ax.plot(
    data["date"],
    data["rate_rub"],
    color=COLORS["CNY"],
    linewidth=2
)

ax.fill_between(
    data["date"],
    data["rate_rub"],
    data["rate_rub"].min(),
    color=COLORS["CNY"],
    alpha=0.12
)

ax.set_title("Динамика курса китайского юаня за 2025 год")
ax.set_xlabel("Дата")
ax.set_ylabel("Курс, руб.")
ax.xaxis.set_major_formatter(mdates.DateFormatter("%m.%Y"))
fig.autofmt_xdate()

save_chart(fig, "02_cny_dynamics.png")


# Chart 3: MapReduce statistics

fig, ax = plt.subplots(figsize=(12, 6))

x = np.arange(len(CURRENCIES))
width = 0.25

for i, (column, label, color) in enumerate([
    ("minimum", "Минимум", "#60A5FA"),
    ("average", "Среднее", "#2563EB"),
    ("maximum", "Максимум", "#1E3A8A")
]):
    bars = ax.bar(
        x + (i - 1) * width,
        historical[column],
        width,
        label=label,
        color=color
    )

    ax.bar_label(bars, fmt="%.2f", padding=3)

ax.set_xticks(x, CURRENCIES)
ax.set_title("Статистика курсов валют — MapReduce")
ax.set_ylabel("Курс, руб.")
ax.legend()
ax.set_ylim(0, historical["maximum"].max() * 1.2)

save_chart(fig, "03_mapreduce_statistics.png")


# Chart 4: Monthly Hive statistics

fig, ax = plt.subplots(figsize=(12, 6))

for currency in CURRENCIES:
    data = monthly[
        monthly["currency"] == currency
    ].sort_values("month")

    index = data["average"] / data["average"].iloc[0] * 100

    ax.plot(
        data["month"],
        index,
        marker="o",
        linewidth=2,
        label=currency,
        color=COLORS[currency]
    )

ax.axhline(100, color="gray", linestyle="--")
ax.set_title("Помесячная динамика валют — Apache Hive")
ax.set_xlabel("Месяц")
ax.set_ylabel("Индекс курса, январь = 100")
ax.xaxis.set_major_formatter(mdates.DateFormatter("%m.%Y"))
ax.legend()
fig.autofmt_xdate()

save_chart(fig, "04_hive_monthly.png")


# Chart 5: Pig top 10

fig, axes = plt.subplots(1, 3, figsize=(18, 7))

for ax, currency in zip(axes, CURRENCIES):

    data = pig[
        pig["currency"] == currency
    ].sort_values("rate")

    bars = ax.barh(
        data["date"].dt.strftime("%d.%m.%Y"),
        data["rate"],
        color=COLORS[currency]
    )

    ax.bar_label(bars, fmt="%.2f", padding=3)
    ax.set_xlim(0, data["rate"].max() * 1.25)
    ax.set_title(currency)
    ax.set_xlabel("Курс, руб.")

fig.suptitle(
    "Топ-10 максимальных курсов — Apache Pig",
    fontsize=18,
    fontweight="bold"
)

save_chart(fig, "05_pig_top10.png")


# Chart 6: Historical and current rates

fig, ax = plt.subplots(figsize=(12, 6))

x = np.arange(len(CURRENCIES))
width = 0.35

bars1 = ax.bar(
    x - width / 2,
    historical["average"],
    width,
    label="Средний курс за 2025 год",
    color="#64748B"
)

bars2 = ax.bar(
    x + width / 2,
    current["rate_rub"],
    width,
    label="Актуальный курс",
    color="#14B8A6"
)

ax.bar_label(bars1, fmt="%.2f", padding=3)
ax.bar_label(bars2, fmt="%.2f", padding=3)

ax.set_xticks(x, CURRENCIES)
ax.set_title("Сравнение исторических и актуальных курсов")
ax.set_ylabel("Курс, руб.")
ax.legend()

ax.set_ylim(
    0,
    max(
        historical["average"].max(),
        current["rate_rub"].max()
    ) * 1.25
)

save_chart(fig, "06_current_comparison.png")


# Combined dashboard

fig, axes = plt.subplots(3, 2, figsize=(22, 18))

for ax, path in zip(axes.flat, chart_files):
    ax.imshow(plt.imread(path))
    ax.axis("off")

fig.suptitle(
    "АНАЛИТИЧЕСКИЙ ДАШБОРД КУРСОВ ВАЛЮТ\n"
    "Apache Kafka · Hadoop · MapReduce · Hive · Pig",
    fontsize=24,
    fontweight="bold"
)

fig.tight_layout(rect=[0, 0, 1, 0.94])

fig.savefig(
    RESULTS / "dashboard.png",
    dpi=180,
    bbox_inches="tight"
)

plt.close(fig)

print("Saved: dashboard.png")


# Comparing MapReduce and Hive

mr_sorted = mr.sort_values(
    ["source", "currency"]
).reset_index(drop=True)

hive_sorted = hive.sort_values(
    ["source", "currency"]
).reset_index(drop=True)

same_keys = mr_sorted[
    ["source", "currency", "count"]
].equals(
    hive_sorted[["source", "currency", "count"]]
)

same_values = np.allclose(
    mr_sorted[["average", "minimum", "maximum"]],
    hive_sorted[["average", "minimum", "maximum"]],
    rtol=0,
    atol=0.000001
)

matching = same_keys and same_values


# Generating report

report = [
    "АНАЛИТИЧЕСКИЙ ОТЧЁТ",
    "=" * 65,
    "Тема: анализ курсов иностранных валют",
    "Источник данных: Центральный банк РФ",
    "",
    f"Исторических записей: {len(batch)}",
    f"Актуальных записей: {len(realtime)}",
    f"Всего записей: {len(batch) + len(realtime)}",
    f"Количество валют: {batch['currency'].nunique()}",
    f"Строк статистики MapReduce: {len(mr)}",
    f"Строк помесячной статистики Hive: {len(monthly)}",
    f"Строк рейтинга Pig: {len(pig)}",
    "",
    "1. ИСТОРИЧЕСКАЯ СТАТИСТИКА",
    "-" * 65
]

for currency in CURRENCIES:
    row = historical.loc[currency]

    report.extend([
        f"{currency}:",
        f"  Количество записей: {int(row['count'])}",
        f"  Средний курс: {row['average']:.4f} руб.",
        f"  Минимальный курс: {row['minimum']:.4f} руб.",
        f"  Максимальный курс: {row['maximum']:.4f} руб.",
        ""
    ])

report.extend([
    "2. ПОМЕСЯЧНАЯ ДИНАМИКА",
    "-" * 65
])

for currency in CURRENCIES:
    data = monthly[
        monthly["currency"] == currency
    ].sort_values("month")

    first = data["average"].iloc[0]
    last = data["average"].iloc[-1]
    change = (last / first - 1) * 100

    report.append(
        f"{currency}: изменение среднемесячного "
        f"курса с января по декабрь: {change:+.2f}%"
    )

report.extend([
    "",
    "3. МАКСИМАЛЬНЫЕ КУРСЫ",
    "-" * 65
])

for currency in CURRENCIES:
    row = pig[
        pig["currency"] == currency
    ].sort_values("rate", ascending=False).iloc[0]

    report.append(
        f"{currency}: {row['rate']:.4f} руб., "
        f"дата: {row['date']:%d.%m.%Y}"
    )

report.extend([
    "",
    "4. АКТУАЛЬНЫЕ КУРСЫ",
    "-" * 65
])

for currency in CURRENCIES:
    row = current.loc[currency]
    rate = row["rate_rub"]
    average = historical.loc[currency, "average"]
    difference = (rate / average - 1) * 100

    report.append(
        f"{currency}: {rate:.4f} руб. "
        f"на {row['date']:%d.%m.%Y}; "
        f"отклонение от среднего за 2025 год: "
        f"{difference:+.2f}%"
    )

report.extend([
    "",
    "5. ПРОВЕРКА РЕЗУЛЬТАТОВ",
    "-" * 65,
    "Результаты MapReduce и Hive совпадают."
    if matching
    else "Обнаружено расхождение MapReduce и Hive.",
    "",
    "6. ЗАКЛЮЧЕНИЕ",
    "-" * 65,
    "Реализован конвейер сбора, передачи, хранения",
    "и аналитической обработки курсов валют.",
    "Выполнена обработка данных с использованием",
    "Apache Kafka, HDFS, MapReduce, Hive и Pig.",
    "Сформирован аналитический дашборд из 6 графиков."
])

report_path = RESULTS / (
    f"report_{datetime.now():%Y%m%d_%H%M%S}.txt"
)

report_path.write_text(
    "\n".join(report),
    encoding="utf-8"
)

print(f"Saved: {report_path.name}")

print("\n=== ANALYTICS RESULTS ===")
print(f"Historical records: {len(batch)}")
print(f"Real-time records: {len(realtime)}")
print(f"Total records: {len(batch) + len(realtime)}")
print(f"MapReduce and Hive match: {matching}")
print(f"Charts created: {len(chart_files)}")
print("Dashboard successfully generated")
print("Report successfully generated")