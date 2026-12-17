"""Turns a results directory of run-linux.sh into the charts and tables of BENCHMARKS.md.

python3 benchmarks/report.py target/jmh-<date> > tables.md
"""

import json
import sys
from html import escape
from pathlib import Path

results = Path(sys.argv[1])
charts = Path(__file__).parent / "charts"

SCHEMES = {
    "light": dict(text="#11151a", muted="#56606c", line="#aab4bf", accent="#94486a", other="#8a96a3"),
    "dark": dict(text="#f1f3f5", muted="#959fab", line="#3f4a57", accent="#f27fa5", other="#667382"),
}
NO_BREAK = "\u00a0"
NS = {"ns/op": 1, "us/op": 1e3, "ms/op": 1e6}


def load(suite):
    found = {}
    for row in json.loads((results / f"{suite}.json").read_text()):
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
    return scaled(values, [(1e6, "ms"), (1e3, "µs"), (1, "ns")])


def millis(values):
    return [f"{value / 1e6:.2f} ms" if value < 1e7 else f"{value / 1e6:.1f} ms" for value in values]


def sizes(values):
    return scaled(values, [(1 << 20, "MB"), (1 << 10, "KB"), (1, "B")])


def table(corner, columns, rows):
    print(f"| {corner} | {' | '.join(columns)} |")
    print(f"| --- |{' ---: |' * len(columns)}")
    for name, cells in rows:
        print(f"| {name} | {' | '.join(cell.replace(' ', NO_BREAK) for cell in cells)} |")
    print()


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
                ours = label.startswith("surreal4s")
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


client = load("Client")
operations = [
    ("findOne", "Read one record by id"),
    ("findHundred", "Read 100 records"),
    ("findThousand", "Read 1,000 records"),
    ("followTwenty", "Follow 20 graph edges"),
    ("insertOne", "Insert one record"),
    ("insertHundred", "Insert 100 records"),
    ("updateOne", "Update one field"),
]


def clients(heading, stacks):
    for measure, shown in (("time", millis), ("memory", sizes)):
        print(f"{heading}, {measure}\n")
        rows = [(title, shown([client[(op, stack)][measure] for stack, _ in stacks])) for op, title in operations]
        table("Operation", [label for _, label in stacks], rows)


clients("Clients", [("java-sdk", "Official Java SDK"), ("surreal4s-cats", "**surreal4s**, cats-effect"), ("surreal4s-zio", "**surreal4s**, ZIO")])
clients("Runtimes", [(f"surreal4s-{r}", n) for r, n in (("cats", "cats-effect"), ("zio", "ZIO"), ("rapid", "rapid"), ("kyo", "Kyo"))])

picked = [(label, client[("findThousand", stack)]["time"]) for stack, label in (("surreal4s-cats", "surreal4s"), ("java-sdk", "Official Java SDK"))]
follow = [(label, client[("followTwenty", stack)]["time"]) for stack, label in (("surreal4s-cats", "surreal4s"), ("java-sdk", "Official Java SDK"))]
chart(
    "clients",
    "Reading from SurrealDB on cats-effect",
    "Time for surreal4s and the official Java SDK. Shorter bars are better.",
    [
        ("Time to read 1,000 records", picked, times([value for _, value in picked])),
        ("Time to follow 20 graph edges", follow, times([value for _, value in follow])),
    ],
)

codecs = [("handWritten", "borer, written by hand"), ("surreal4s", "surreal4s"), ("borer", "borer, derived")]
found = load("OrderCodec")
columns = []
for way in ("Decode", "Encode"):
    for measure, shown in (("time", times), ("memory", sizes)):
        columns.append(shown([found[(codec + way,)][measure] for codec, _ in codecs]))
print("Order\n")
rows = [(f"**{label}**" if codec == "surreal4s" else label, [column[i] for column in columns]) for i, (codec, label) in enumerate(codecs)]
table("Codec", ["Read: time", "Read: memory", "Write: time", "Write: memory"], rows)
panels = []
for way, heading in (("Decode", "CBOR bytes to a case class"), ("Encode", "A case class to CBOR bytes")):
    values = [found[(codec + way,)]["time"] for codec, _ in codecs]
    panels.append((heading, [(label, value) for (_, label), value in zip(codecs, values)], times(values)))
chart("codecs", "Encoding and decoding one order", "Time per order for three codecs. Shorter bars are better.", panels)

for path in sorted(results.glob("*.json")):
    if path.stem in ("ping", "smoke"):
        continue
    print(f"{path.stem}\n")
    table(
        "Benchmark",
        ["Time", "± 99.9%", "Memory"],
        [(f"`{' '.join(key)}`", [times([r['time']])[0], times([r['error']])[0], sizes([r['memory']])[0]]) for key, r in load(path.stem).items()],
    )
