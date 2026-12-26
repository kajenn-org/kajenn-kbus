# Copyright 2026 Softwell S.r.l.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Markdown summary of the JSON lines written by ``benchmarks/streams.py``.

One row per configuration and label: median, min and max over the repeats.
Then one table per comparison ``A:B`` given with ``--compare``: the ratio of
the medians A/B and where the min-max ranges stand. ``overlap`` means the run
does not separate the two revisions; ``apart, higher`` and ``apart, lower``
say on which side A is. Every configuration is listed, whatever its outcome.
"""

import argparse
import collections
import json
import statistics


class Summary:
    """The samples of one run, grouped by configuration and label."""

    def __init__(self, path: str, comparisons: list[tuple[str, str]]) -> None:
        self.comparisons = comparisons
        self.groups: dict[tuple, dict[str, list[dict]]] = collections.defaultdict(
            lambda: collections.defaultdict(list)
        )
        with open(path) as samples:
            for line in samples:
                sample = json.loads(line)
                key = (sample["transport"], sample["scenario"], sample["payload"], sample["window"])
                self.groups[key][sample["label"]].append(sample)

    def get_spread(self, samples: list[dict], field: str) -> tuple[float, float, float]:
        values = [sample[field] for sample in samples]
        return statistics.median(values), min(values), max(values)

    def get_comparison(self, by_label: dict[str, list[dict]], first: str, second: str, field: str) -> str:
        if first not in by_label or second not in by_label:
            return "n/a"
        a = self.get_spread(by_label[first], field)
        b = self.get_spread(by_label[second], field)
        if b[0] == 0:
            return "n/a"
        if a[1] > b[2]:
            position = "apart, higher"
        elif a[2] < b[1]:
            position = "apart, lower"
        else:
            position = "overlap"
        return f"{a[0] / b[0]:.3f} ({position})"

    def get_comparison_table(self, first: str, second: str) -> list[str]:
        lines = [
            "",
            f"### {first} / {second}",
            "",
            "Ratio of the medians. msg/s: higher is faster. CPU µs/msg and credit frames: "
            "lower is less.",
            "",
            "| transport | scenario | payload | window | msg/s | CPU µs/msg | credit frames |",
            "|---|---|---|---|---|---|---|",
        ]
        for key in sorted(self.groups):
            by_label = self.groups[key]
            lines.append(
                f"| {' | '.join(str(part) for part in key)} "
                f"| {self.get_comparison(by_label, first, second, 'messages_per_s')} "
                f"| {self.get_comparison(by_label, first, second, 'cpu_us_per_message')} "
                f"| {self.get_comparison(by_label, first, second, 'credit_frames')} |"
            )
        return lines

    @property
    def markdown(self) -> str:
        lines = [
            "| transport | scenario | payload | window | label | n | msg/s median [min-max] "
            "| CPU µs/msg median [min-max] | credit frames median | max RSS KiB |",
            "|---|---|---|---|---|---|---|---|---|---|",
        ]
        for key in sorted(self.groups):
            by_label = self.groups[key]
            for label in sorted(by_label):
                samples = by_label[label]
                rate = self.get_spread(samples, "messages_per_s")
                cpu = self.get_spread(samples, "cpu_us_per_message")
                credits = self.get_spread(samples, "credit_frames")
                rss = max(sample["max_rss_kib"] for sample in samples)
                lines.append(
                    f"| {' | '.join(str(part) for part in key)} | {label} | {len(samples)} "
                    f"| {rate[0]:.0f} [{rate[1]:.0f}-{rate[2]:.0f}] "
                    f"| {cpu[0]:.1f} [{cpu[1]:.1f}-{cpu[2]:.1f}] "
                    f"| {credits[0]:.0f} | {rss} |"
                )
        for first, second in self.comparisons:
            lines.extend(self.get_comparison_table(first, second))
        return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("samples")
    parser.add_argument(
        "--compare", action="append", default=[], metavar="A:B",
        help="labels to compare, A over B; repeatable",
    )
    options = parser.parse_args()
    comparisons = [tuple(pair.split(":", 1)) for pair in options.compare]
    print(Summary(options.samples, comparisons).markdown)


if __name__ == "__main__":
    main()
