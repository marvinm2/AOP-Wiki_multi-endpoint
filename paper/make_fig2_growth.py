"""Figure 2: growth of the AOP-Wiki across its quarterly releases.

Runs the dashboard's own entity-count query (methodology note
``aop_entity_counts``) once per entity class against the versioned endpoint,
and writes the figure plus the data behind it:

    figures/figure2_growth.pdf
    figures/figure2_growth.csv

Usage:
    python make_fig2_growth.py [--endpoint URL]
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import pathlib
import urllib.parse
import urllib.request

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ENDPOINT = "https://aopwiki-multirdf.vhp4safety.nl/sparql"
GRAPH_PREFIX = "http://aopwiki.org/graph/"

# Same classes as the dashboard's aop_entity_counts view.
SERIES = [
    # label, class IRI, VHP4Safety brand colour, marker
    ("AOPs", "http://aopkb.org/aop_ontology#AdverseOutcomePathway", "#29235C", "o"),
    ("Key events", "http://aopkb.org/aop_ontology#KeyEvent", "#307BBF", "s"),
    ("Key-event relationships", "http://aopkb.org/aop_ontology#KeyEventRelationship", "#E6007E", "^"),
    ("Stressors", "http://ncicb.nci.nih.gov/xml/owl/EVS/Thesaurus.owl#C54571", "#EB5B25", "D"),
]

QUERY = """SELECT ?graph (COUNT(?e) AS ?count)
WHERE {{
  GRAPH ?graph {{ ?e a <{cls}> . }}
  FILTER(STRSTARTS(STR(?graph), "{prefix}"))
}}
GROUP BY ?graph
ORDER BY ?graph"""


def run(endpoint: str, query: str) -> list[dict]:
    data = urllib.parse.urlencode({"query": query}).encode()
    req = urllib.request.Request(
        endpoint, data=data,
        headers={"Accept": "application/sparql-results+json",
                 "User-Agent": "aopwiki-paper-figures"},
    )
    with urllib.request.urlopen(req, timeout=120) as resp:
        return json.load(resp)["results"]["bindings"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--endpoint", default=ENDPOINT)
    ap.add_argument("--outdir", default="figures")
    args = ap.parse_args()
    outdir = pathlib.Path(args.outdir)
    outdir.mkdir(parents=True, exist_ok=True)

    table: dict[str, dict[str, int]] = {}
    for label, cls, _, _ in SERIES:
        for b in run(args.endpoint, QUERY.format(cls=cls, prefix=GRAPH_PREFIX)):
            version = b["graph"]["value"][len(GRAPH_PREFIX):]
            table.setdefault(version, {})[label] = int(b["count"]["value"])
    versions = sorted(table)

    with open(outdir / "figure2_growth.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["version"] + [s[0] for s in SERIES])
        for v in versions:
            w.writerow([v] + [table[v].get(s[0], 0) for s in SERIES])

    dates = [dt.date.fromisoformat(v) for v in versions]
    plt.rcParams.update({"font.size": 8, "font.family": "DejaVu Sans",
                         "pdf.fonttype": 42})
    fig, ax = plt.subplots(figsize=(4.3, 2.6))
    for label, _, colour, marker in SERIES:
        ax.plot(dates, [table[v].get(label, 0) for v in versions],
                color=colour, marker=marker, markersize=2.6, linewidth=1.3,
                label=label)
    ax.set_xlabel("AOP-Wiki release (named graph)")
    ax.set_ylabel("Distinct entities")
    ax.set_ylim(bottom=0)
    ax.grid(axis="y", linewidth=0.4, alpha=0.5)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.legend(frameon=False, fontsize=6.5, loc="upper left")
    fig.tight_layout()
    fig.savefig(outdir / "figure2_growth.pdf")

    first, last = versions[0], versions[-1]
    print(f"{len(versions)} versions, {first} .. {last}")
    for label, *_ in SERIES:
        print(f"  {label}: {table[first].get(label)} -> {table[last].get(label)}")


if __name__ == "__main__":
    main()
