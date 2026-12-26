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
For two labels, the ratio of the medians and whether their min-max ranges
overlap. Overlapping ranges mean the run does not separate the two revisions.
"""

import argparse
import collections
import json
import statistics


class Summary:
    """The samples of one run, grouped by configuration and label."""

    def __init__(self, path: str, baseline: str, candidate: str) -> None:
        self.baseline = baseline
        self.candidate = candidate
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

    def get_comparison(self, by_label: dict[str, list[dict]], field: str) -> str:
        if self.baseline not in by_label or self.candidate not in by_label:
            return "n/a"
        base = self.get_spread(by_label[self.baseline], field)
        cand = self.get_spread(by_label[self.candidate], field)
        if base[0] == 0:
            return "n/a"
        overlap = cand[1] <= base[2] and base[1] <= cand[2]
        return f"{cand[0] / base[0]:.3f} ({'ranges overlap' if overlap else 'ranges apart'})"

    @property
    def markdown(self) -> str:
        lines = [
            "| transport | scenario | payload | window | label | n | msg/s median [min-max] "
            "| CPU µs/msg median | credit frames median | max RSS KiB |",
            "|---|---|---|---|---|---|---|---|---|---|",
        ]
        comparisons = [
            "",
            f"Ratios {self.candidate}/{self.baseline} of the medians:",
            "",
            "| transport | scenario | payload | window | msg/s | CPU µs/msg | credit frames |",
            "|---|---|---|---|---|---|---|",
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
                    f"| {rate[0]:.0f} [{rate[1]:.0f}-{rate[2]:.0f}] | {cpu[0]:.1f} "
                    f"| {credits[0]:.0f} | {rss} |"
                )
            comparisons.append(
                f"| {' | '.join(str(part) for part in key)} "
                f"| {self.get_comparison(by_label, 'messages_per_s')} "
                f"| {self.get_comparison(by_label, 'cpu_us_per_message')} "
                f"| {self.get_comparison(by_label, 'credit_frames')} |"
            )
        return "\n".join(lines + comparisons) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("samples")
    parser.add_argument("--baseline", default="baseline")
    parser.add_argument("--candidate", default="candidate")
    options = parser.parse_args()
    print(Summary(options.samples, options.baseline, options.candidate).markdown)


if __name__ == "__main__":
    main()
