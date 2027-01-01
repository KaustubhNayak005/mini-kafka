#!/usr/bin/env python3
"""Draws the charts of docs/EVALUATION.md from the CSV files in docs/results.

Needs nothing but Python. Lines connect the medians; the pale band around a
line goes from the slowest to the fastest run.
"""

import collections
import csv
import math
import pathlib
import statistics

RESULTS = pathlib.Path(__file__).resolve().parent.parent / "docs" / "results"
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"  # blue is always what mini-kafka does
INK, SOFT, GRID = "#191919", "#5f5f5f", "#e6e6e6"


def read(name, x, y, series=None, label="", **only):
    """Returns {series: {x: [the value of each run]}}, from the rows where the columns in `only` fit."""
    data = collections.defaultdict(lambda: collections.defaultdict(list))
    with open(RESULTS / f"{name}.csv", newline="") as file:
        for row in csv.DictReader(file):
            if any(row[column] != wanted for column, wanted in only.items()):
                continue
            data[row[series] if series else label][float(row[x])].append(float(row[y]))
    return data


class Panel:
    """One plot: `lines` is a list of (label, colour, {x: [values]})."""

    def __init__(self, title, lines, x_title, x_ticks, y_ticks, log_y=False):
        self.title, self.lines, self.x_title = title, lines, x_title
        self.x_ticks, self.y_ticks, self.log_y = x_ticks, y_ticks, log_y

    def draw(self, left, top, width, height, label_room):
        right, bottom = left + width - label_room, top + height
        xs = [value for value, _ in self.x_ticks]
        low, high = self.y_ticks[0][0], self.y_ticks[-1][0]
        scale = math.log10 if self.log_y else float

        def px(x):
            # The steps are factors of 2, 4 or 10, so they get equal distances.
            return left + 14 + (right - left - 28) * math.log(x / xs[0]) / math.log(xs[-1] / xs[0])

        def py(y):
            return bottom - height * (scale(y) - scale(low)) / (scale(high) - scale(low))

        out = [text(left, top - 18, self.title, 14, bold=True)]
        for value, name in self.y_ticks:
            out.append(f'<line x1="{left}" y1="{py(value):.1f}" x2="{right}" y2="{py(value):.1f}" stroke="{GRID}"/>')
            out.append(text(left - 8, py(value) + 4, name, 12, "end", SOFT))
        for value, name in self.x_ticks:
            out.append(text(px(value), bottom + 20, name, 12, "middle", SOFT))
        out.append(text((left + right) / 2, bottom + 40, self.x_title, 12, "middle", SOFT))

        ends = []
        for label, colour, points in self.lines:
            order = sorted(points)
            band = [(px(x), py(max(points[x]))) for x in order] + [(px(x), py(min(points[x]))) for x in reversed(order)]
            out.append(f'<polygon points="{path(band)}" fill="{colour}" fill-opacity="0.15"/>')
            middle = [(px(x), py(statistics.median(points[x]))) for x in order]
            out.append(f'<polyline points="{path(middle)}" fill="none" stroke="{colour}" stroke-width="2" stroke-linejoin="round"/>')
            for x, y in middle:
                out.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="4" fill="{colour}" stroke="#ffffff" stroke-width="2"/>')
            ends.append([middle[-1][1], middle[-1][0], label])
        if len(self.lines) > 1:
            last = -math.inf
            for y, x, label in sorted(ends):
                last = max(y, last + 16)  # lines that end close together still get readable names
                out.append(text(x + 12, last + 4, label, 12))
        return out


def path(points):
    return " ".join(f"{x:.1f},{y:.1f}" for x, y in points)


def text(x, y, content, size, anchor="start", colour=INK, bold=False):
    weight = ' font-weight="600"' if bold else ""
    return f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" text-anchor="{anchor}" fill="{colour}"{weight}>{content}</text>'


def save(name, summary, panels, label_room):
    width, height = 960, 340
    each = width / len(panels)
    body = []
    for i, panel in enumerate(panels):
        body += panel.draw(i * each + 62, 52, each - 72, 220, label_room)
    content = "\n".join("  " + line for line in body)
    (RESULTS / f"{name}.svg").write_text(
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" height="{height}" '
        f'role="img" aria-label="{summary}" font-family="system-ui, \'Segoe UI\', Helvetica, Arial, sans-serif">\n'
        f'  <title>{summary}</title>\n  <rect width="{width}" height="{height}" rx="10" fill="#ffffff"/>\n{content}\n</svg>\n',
        encoding="utf-8", newline="\n")


def ticks(*values):
    return [(value, f"{value:,}") for value in values]


def group_commit():
    def lines(column):
        now = read("group-commit", "writers", column, "mode")
        first = read("group-commit-first-version", "writers", column, "mode")
        return [("one flush each", ORANGE, now["separate"]), ("first version", AQUA, first["shared"]),
                ("now", BLUE, now["shared"])]

    writers = ticks(1, 2, 4, 8, 16, 32, 64)
    save("group-commit", "With 64 writers, shared flushes bring about 12,000 appends per second instead of about 500.", [
        Panel("Appends per second", lines("appends_per_s"), "writers at the same time", writers,
              [(100, "100"), (1000, "1,000"), (10_000, "10,000"), (100_000, "100,000")], log_y=True),
        Panel("Waiting time in ms, 99th percentile", lines("p99_ms"), "writers at the same time", writers,
              [(1, "1"), (10, "10"), (100, "100"), (1000, "1,000"), (10_000, "10,000")], log_y=True)], 100)


def zero_copy():
    sizes = [(4, "4 KB"), (16, "16 KB"), (64, "64 KB"), (256, "256 KB"), (1024, "1 MB"), (4096, "4 MB")]

    def lines(column):
        data = read("zero-copy", "fetch_kb", column, "mode")
        return [("read and send", ORANGE, data["copy"]), ("sendfile", BLUE, data["sendfile"])]

    save("zero-copy", "For fetches of 4 MB, sendfile is about three times as fast as reading and sending. For small ones there is no difference.", [
        Panel("GB per second", lines("gb_per_s"), "size of a fetch", sizes, ticks(0, 2, 4, 6, 8, 10)),
        Panel("Broker CPU seconds per GB", lines("broker_cpu_s_per_gb"), "size of a fetch", sizes,
              [(0.1, "0.1"), (1, "1"), (10, "10"), (100, "100")], log_y=True)], 100)


def batches():
    data = read("batches", "batch", "messages_per_s", "fsync")
    save("batches", "Larger batches bring far more messages per second, with and without waiting for the disk.", [
        Panel("Messages per second", [("--fsync never", AQUA, data["never"]), ("--fsync always", BLUE, data["always"])],
              "messages in one request", ticks(1, 10, 100, 1000, 10_000),
              [(100, "100"), (1000, "1,000"), (10_000, "10,000"), (100_000, "100,000"), (1_000_000, "1 million"),
               (10_000_000, "10 million")], log_y=True)], 120)


def sparse_index():
    steps = [(256, "256 B"), (1024, "1 KB"), (4096, "4 KB"), (16_384, "16 KB"), (65_536, "64 KB"), (262_144, "256 KB"),
             (1_048_576, "1 MB")]

    def line(column):
        return [("", BLUE, read("sparse-index", "index_every_bytes", column)[""])]

    save("sparse-index", "Up to one index entry per 4 KB, searching takes about 1.2 microseconds. Beyond that it gets slower.", [
        Panel("Time to find a message in µs, median", line("lookup_p50_us"), "one index entry every", steps,
              [(1, "1"), (10, "10"), (100, "100"), (1000, "1,000")], log_y=True),
        Panel("Index size in MB per GB of messages", line("index_mb_per_gb"), "one index entry every", steps,
              [(0.001, "0.001"), (0.01, "0.01"), (0.1, "0.1"), (1, "1"), (10, "10"), (100, "100")], log_y=True)], 10)


def recovery():
    data = read("recovery", "log_mb", "seconds", "mode")
    save("recovery", "With segments, starting takes about the same time however large the log is.", [
        Panel("Seconds to open one partition", [("one file", ORANGE, data["one-file"]), ("segments of 64 MB", BLUE, data["segments"])],
              "size of the log", [(64, "64 MB"), (128, "128 MB"), (256, "256 MB"), (512, "512 MB"), (1024, "1 GB")],
              [(0, "0"), (0.25, "0.25"), (0.5, "0.5"), (0.75, "0.75"), (1, "1")])], 140)


def followers():
    def lines(fsync):
        data = read("followers", "batch", "p50_ms", "setup", fsync=fsync)
        return [("no follower", ORANGE, data["no follower"]), ("waiting for 1", BLUE, data["waiting for 1"]),
                ("waiting for 2", AQUA, data["waiting for 2"])]

    sizes = ticks(1, 10, 100, 1000)
    save("followers", "With a flush before every answer, a request takes about twice as long when it waits for a follower. Without flushes the difference is about 0.3 milliseconds.", [
        Panel("--fsync always: ms until a request is confirmed", lines("always"), "messages in one request", sizes, ticks(0, 2, 4, 6, 8, 10, 12)),
        Panel("--fsync never: ms until a request is confirmed", lines("never"), "messages in one request", sizes,
              [(0, "0"), (0.25, "0.25"), (0.5, "0.5"), (0.75, "0.75"), (1, "1"), (1.25, "1.25")])], 100)


if __name__ == "__main__":
    for chart in (group_commit, zero_copy, batches, sparse_index, recovery, followers):
        chart()
