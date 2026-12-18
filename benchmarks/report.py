"""Turns a results directory of run-linux.sh into the tables and charts of BENCHMARKS.md.

python3 benchmarks/report.py target/jmh-<date>                                  # print every table
python3 benchmarks/report.py target/jmh-<date> --write BENCHMARKS.md README.md  # fill the marked sections

A marked section is the text between <!-- report:NAME --> and <!-- /report -->. The charts go to benchmarks/charts.
"""

import json
import re
import sys
from html import escape
from pathlib import Path

args = sys.argv[1:]
if not args or args[0].startswith("-"):
    raise SystemExit(__doc__)
results = Path(args[0])
targets = [Path(arg) for arg in args[2:]] if args[1:2] == ["--write"] else []
charts = Path(__file__).parent / "charts"

SCHEMES = {
    "light": dict(text="#11151a", line="#aab4bf", accent="#ffcb38", other="#8a96a3"),
    "dark": dict(text="#f1f3f5", line="#3f4a57", accent="#ffcb38", other="#667382"),
}
NO_BREAK = " "
NS = {"ns/op": 1, "us/op": 1e3, "ms/op": 1e6, "s/op": 1e9}


def load(suite):
    path = results / f"{suite}.json"
    if not path.exists():
        return None
    found = {}
    for row in json.loads(path.read_text()):
        metric = row["primaryMetric"]
        unit = NS[metric["scoreUnit"]]
        key = (row["benchmark"].rsplit(".", 1)[1], *row.get("params", {}).values())
        found[key] = dict(
            time=metric["score"] * unit,
            error=metric["scoreError"] * unit,
            memory=row["secondaryMetrics"]["gc.alloc.rate.norm"]["score"],
        )
    return found


def digits(value):
    return f"{value:,.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def scaled(values, steps):
    size, unit = next((step for step in steps if max(values) >= step[0]), steps[-1])
    return [f"{digits(value / size)} {unit}" for value in values]


def times(values):
    return scaled(values, [(1e9, "s"), (1e6, "ms"), (1e3, "µs"), (1, "ns")])


def clock(values):
    return [times([value])[0] for value in values]


def sizes(values):
    return [scaled([value], [(1 << 30, "GB"), (1 << 20, "MB"), (1 << 10, "KB"), (1, "B")])[0] for value in values]


def table(corner, columns, rows):
    lines = [f"| {corner} | {' | '.join(columns)} |", f"| --- |{' ---: |' * len(columns)}"]
    for name, cells in rows:
        lines.append(f"| {name} | {' | '.join(cell.replace(' ', NO_BREAK) for cell in cells)} |")
    return "\n".join(lines)


def chart(name, title, description, panels):
    width, left, right, bar, step = 480, 176, 72, 18, 30
    for scheme, ink in SCHEMES.items():
        y, body = 26, []
        for heading, rows, shown in panels:
            body.append(f'<text x="0" y="{y}" font-size="15" font-weight="600" fill="{ink["text"]}">{escape(heading)}</text>')
            top = y + 14
            longest = max(value for _, value in rows)
            for i, (label, value) in enumerate(rows):
                row = top + i * step
                ours = label.startswith("clickhouse4s")
                length = max(4, value / longest * (width - left - right))
                weight = ' font-weight="600"' if ours else ""
                body.append(f'<text x="{left - 12}" y="{row + 14}" text-anchor="end" font-size="15"{weight} fill="{ink["text"]}">{escape(label)}</text>')
                body.append(
                    f'<path d="M{left} {row}h{length - 4:.1f}a4 4 0 0 1 4 4v{bar - 8}a4 4 0 0 1 -4 4H{left}z" fill="{ink["accent" if ours else "other"]}"/>'
                )
                body.append(f'<text x="{left + length + 8:.1f}" y="{row + 14}" font-size="15"{weight} fill="{ink["text"]}">{escape(shown[i])}</text>')
            bottom = top + len(rows) * step - (step - bar)
            body.append(f'<path d="M{left} {top - 4}V{bottom + 4}" stroke="{ink["line"]}"/>')
            y = bottom + 46
        height = y - 34
        svg = (
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" height="{height}" role="img" '
            f"font-family=\"'IBM Plex Sans', 'Segoe UI', Helvetica, Arial, sans-serif\">\n"
            f"<title>{escape(title)}</title>\n<desc>{escape(description)}</desc>\n" + "\n".join(body) + "\n</svg>\n"
        )
        charts.mkdir(exist_ok=True)
        (charts / f"{name}-{scheme}.svg").write_text(svg, encoding="utf8", newline="\n")


sections = {}
notes = []

OPERATIONS = [
    ("readOne", "Read one row by key"),
    ("readTenThousand", "Read 10,000 rows"),
    ("streamMillion", "Stream 1,000,000 rows"),
    ("aggregate", "GROUP BY over 1,000,000 rows"),
    ("insertOneRow", "Insert one row"),
    ("insertTenThousand", "Insert 10,000 rows"),
]
CLIENTS = [
    ("client-v2", "client-v2"),
    ("jdbc", "JDBC"),
    ("crobox", "crobox"),
    ("clickhouse4s-native", "**clickhouse4s**, Native"),
    ("clickhouse4s-http", "**clickhouse4s**, HTTP"),
]
RUNTIMES = [
    ("clickhouse4s-native", "cats-effect"),
    ("clickhouse4s-native-zio", "ZIO"),
    ("clickhouse4s-native-rapid", "rapid"),
    ("clickhouse4s-native-kyo", "Kyo"),
]
CHART_LABELS = {
    "clickhouse4s-native": "clickhouse4s, Native",
    "clickhouse4s-http": "clickhouse4s, HTTP",
    "client-v2": "client-v2",
    "jdbc": "JDBC",
    "crobox": "crobox",
}


def spread(values):
    return max(values) / min(values) - 1


client = load("Client")
if client:

    def grid(stacks, measure, shown):
        rows = []
        for op, title in OPERATIONS:
            if all((op, stack) in client for stack, _ in stacks):
                rows.append((title, shown([client[(op, stack)][measure] for stack, _ in stacks])))
        return table("Operation", [label for _, label in stacks], rows)

    sections["clients-time"] = grid(CLIENTS, "time", clock)
    sections["clients-memory"] = grid(CLIENTS, "memory", sizes)
    sections["runtimes-time"] = grid(RUNTIMES, "time", clock)
    sections["runtimes-memory"] = grid(RUNTIMES, "memory", sizes)

    probe = [("clickhouse4s-native", "Default, a probe on every reuse"), ("clickhouse4s-native-probe-1s", "`probeAfter = 1.second`")]
    if all(("readOne", stack) in client for stack, _ in probe):
        rows = [(title, clock([client[(op, stack)]["time"] for stack, _ in probe])) for op, title in OPERATIONS if op in ("readOne", "insertOneRow", "aggregate")]
        sections["probe"] = table("Operation", [label for _, label in probe], rows)

    for op, _ in OPERATIONS:
        memory = [client[(op, stack)]["memory"] for stack, _ in RUNTIMES if (op, stack) in client]
        if len(memory) == len(RUNTIMES):
            notes.append(f"runtimes, {op}: memory differs by {spread(memory):.0%} between the four")
    errors = [row["error"] / row["time"] for row in client.values() if row["time"]]
    notes.append(f"clients: the 99.9% error is at most {max(errors):.0%} of the score, the median {sorted(errors)[len(errors) // 2]:.0%}")

    panels = []
    for op, heading in (("readTenThousand", "Time to read 10,000 rows"), ("streamMillion", "Time to stream 1,000,000 rows"), ("insertTenThousand", "Time to insert 10,000 rows")):
        picked = [(CHART_LABELS[stack], client[(op, stack)]["time"]) for stack in CHART_LABELS if (op, stack) in client]
        if picked:
            panels.append((heading, picked, times([value for _, value in picked])))
    if panels:
        summary = ". ".join(f"{heading}: " + ", ".join(f"{label}: {shown}" for (label, _), shown in zip(rows, values)) for heading, rows, values in panels)
        chart("clients", "ClickHouse clients on the same server", "Shorter bars are better. " + summary, panels)
        sections["chart"] = "\n".join(
            [
                "<picture>",
                '  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/clients-dark.svg">',
                f'  <img src="benchmarks/charts/clients-light.svg" width="480" alt="{escape(summary, quote=True)}">',
                "</picture>",
            ]
        )

    if all((op, stack) in client for op in ("readTenThousand", "insertTenThousand") for stack, _ in CLIENTS):
        stacks = [stack for stack, _ in CLIENTS]
        labels = ["client-v2", "JDBC", "crobox", "**clickhouse4s**, Native", "**clickhouse4s**, HTTP"]
        rows = [(title, clock([client[(op, stack)]["time"] for stack in stacks])) for op, title in OPERATIONS if op in ("readTenThousand", "streamMillion", "insertTenThousand")]
        sections["readme"] = table("Operation", labels, rows)

codec = load("EventCodec")
if codec:
    rows = []
    for prefix, label in (("native", "Native block, used over TCP"), ("rowBinary", "RowBinary, used over HTTP")):
        cells = []
        for way in ("Read", "Write"):
            row = codec.get((prefix + way,))
            cells += [times([row["time"]])[0], sizes([row["memory"]])[0]] if row else ["", ""]
        rows.append((label, cells))
    sections["codec"] = table("Format", ["Read: time", "Read: memory", "Write: time", "Write: memory"], rows)
    errors = [row["error"] / row["time"] for row in codec.values() if row["time"]]
    notes.append(f"codec: the 99.9% error is at most {max(errors):.0%} of the score")

inserts = load("Insert")
if inserts:
    ways = [
        ("insertOneUnprepared", "One row, `values` without `prepare`"),
        ("insertOnePrepared", "One row, a prepared writer"),
        ("insertTenThousandPrepared", "10,000 rows, a prepared writer"),
        ("bufferTenThousandInBatchesOf500", "10,000 rows through `buffered`, batches of 500"),
        ("bufferTenThousandInOneBatch", "10,000 rows through `buffered`, one batch"),
    ]
    rows = [(label, [times([inserts[(way,)]["time"]])[0], sizes([inserts[(way,)]["memory"]])[0]]) for way, label in ways if (way,) in inserts]
    sections["inserts"] = table("Insert", ["Time", "Memory"], rows)

for name, text in sections.items():
    print(f"<!-- report:{name} -->\n{text}\n")
for note in notes:
    print(f"Note: {note}")
print()
for path in sorted(results.glob("*.json")):
    if path.stem == "smoke":
        continue
    print(f"{path.stem}\n")
    rows = [(f"`{' '.join(key)}`", [times([r['time']])[0], times([r['error']])[0], sizes([r['memory']])[0]]) for key, r in load(path.stem).items()]
    print(table("Benchmark", ["Time", "± 99.9%", "Memory"], rows) + "\n")

MARKED = re.compile(r"(<!-- report:([a-z-]+) -->)(.*?)(<!-- /report -->)", re.S)
for target in targets:
    raw = target.read_bytes().decode("utf8")
    newline = "\r\n" if "\r\n" in raw else "\n"
    text = raw.replace("\r\n", "\n")
    missing = []

    def fill(match):
        name = match.group(2)
        if name not in sections:
            missing.append(name)
            return match.group(0)
        return f"{match.group(1)}\n\n{sections[name]}\n\n{match.group(4)}"

    text = MARKED.sub(fill, text)
    target.write_bytes(text.replace("\n", newline).encode("utf8"))
    print(f"Wrote {target}" + (f", left without results: {', '.join(missing)}" if missing else ""))
