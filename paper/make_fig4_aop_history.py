"""Figure 4: the key events of one AOP in every quarterly release.

Asks the versioned endpoint, per release, which key events AOP 138 contains and
in which role, and writes the figure plus the data behind it:

    figures/figure4_aop138.pdf
    figures/figure4_aop138.csv

Usage: python make_fig4_aop_history.py [--aop 138] [--outdir figures]
"""
from __future__ import annotations

import argparse
import csv
import json
import pathlib
import urllib.parse
import urllib.request

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Patch, Rectangle  # noqa: E402

ENDPOINT = "https://aopwiki-multirdf.vhp4safety.nl/sparql"
PREFIX = "http://aopwiki.org/graph/"
ROLES = {  # role: (label, VHP4Safety brand colour)
    "MIE": ("Molecular initiating event", "#EB5B25"),
    "KE": ("Key event", "#307BBF"),
    "AO": ("Adverse outcome", "#E6007E"),
}
QUERY = """PREFIX aopo: <http://aopkb.org/aop_ontology#>
PREFIX dc: <http://purl.org/dc/elements/1.1/>
SELECT ?graph ?ke ?title ?mie ?ao
WHERE {{
  GRAPH ?graph {{
    <https://identifiers.org/aop/{aop}> aopo:has_key_event ?ke .
    ?ke dc:title ?title .
    BIND(EXISTS {{ <https://identifiers.org/aop/{aop}> aopo:has_molecular_initiating_event ?ke }} AS ?mie)
    BIND(EXISTS {{ <https://identifiers.org/aop/{aop}> aopo:has_adverse_outcome ?ke }} AS ?ao)
  }}
  FILTER(STRSTARTS(STR(?graph), "http://aopwiki.org/graph/"))
}}
ORDER BY ?graph"""


def run(query: str) -> list[dict]:
    req = urllib.request.Request(
        ENDPOINT, data=urllib.parse.urlencode({"query": query}).encode(),
        headers={"Accept": "application/sparql-results+json", "User-Agent": "python-urllib"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        return [{k: v["value"] for k, v in b.items()} for b in json.load(resp)["results"]["bindings"]]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--aop", default="138")
    ap.add_argument("--outdir", default="figures")
    args = ap.parse_args()
    out = pathlib.Path(args.outdir)
    out.mkdir(parents=True, exist_ok=True)

    versions = sorted({r["g"][len(PREFIX):] for r in run(
        "SELECT DISTINCT ?g WHERE { GRAPH ?g { ?a a <http://aopkb.org/aop_ontology#AdverseOutcomePathway> } "
        "FILTER(STRSTARTS(STR(?g), 'http://aopwiki.org/graph/')) }")})
    role: dict[int, dict[str, str]] = {}
    title: dict[int, str] = {}
    for r in run(QUERY.format(aop=args.aop)):
        ke, v = int(r["ke"].rsplit("/", 1)[-1]), r["graph"][len(PREFIX):]
        role.setdefault(ke, {})[v] = "MIE" if r["mie"] in ("1", "true") else "AO" if r["ao"] in ("1", "true") else "KE"
        title[ke] = r["title"].strip()  # rows are ordered by release, so the last title stays

    order = {"MIE": 0, "KE": 1, "AO": 2}
    # by role, then replaced key events next to their successor at the end of the group
    kes = sorted(role, key=lambda k: (order[role[k][max(role[k])]], len(role[k]) < len(versions), min(role[k]), k))

    with open(out / f"figure4_aop{args.aop}.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["key_event", "title"] + versions)
        for k in kes:
            w.writerow([k, title[k]] + [role[k].get(v, "") for v in versions])

    plt.rcParams.update({"font.size": 7.5, "font.family": "DejaVu Sans", "pdf.fonttype": 42})
    fig, ax = plt.subplots(figsize=(5.4, 2.8))
    for y, k in enumerate(kes):
        for x, v in enumerate(versions):
            if v in role[k]:
                ax.add_patch(Rectangle((x - 0.42, y - 0.38), 0.84, 0.76, color=ROLES[role[k][v]][1], linewidth=0))
    ax.set_xlim(-0.8, len(versions) - 0.2)
    ax.set_ylim(len(kes) - 0.4, -0.6)
    ax.set_yticks(range(len(kes)), [f"{title[k]} (KE {k})" for k in kes], fontsize=7)
    first = [next(i for i, v in enumerate(versions) if v.startswith(y)) for y in sorted({v[:4] for v in versions})]
    ax.set_xticks(first, [versions[i][:4] if int(versions[i][:4]) % 2 == 0 else "" for i in first], fontsize=7)
    ax.set_xlabel("AOP-Wiki release (ticks: first of each year)", fontsize=7.5)
    ax.tick_params(axis="y", length=0)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.legend(handles=[Patch(color=c, label=l) for l, c in ROLES.values()], frameon=False, fontsize=7,
              ncol=3, loc="lower right", bbox_to_anchor=(1.0, 1.0), handlelength=1, columnspacing=1.2)
    fig.tight_layout()
    fig.savefig(out / f"figure4_aop{args.aop}.pdf")
    print(len(versions), "releases;", len(kes), "key events")
    for k in kes:
        print(f"  KE {k} {title[k]}: {min(role[k])} .. {max(role[k])} ({len(role[k])} releases), {sorted(set(role[k].values()))}")


if __name__ == "__main__":
    main()
