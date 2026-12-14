#!/usr/bin/env python3
"""Helpers for the example queries in examples/ (#32).

Each example is one .ttl file in examples/, in the format of SIB's
sparql-examples (https://github.com/sib-swiss/sparql-examples) with the Snorql
terms. CI checks and publishes them with the tooling of wikipathways/Snorql-UI
(.github/workflows/examples.yml). This script does what that tooling does not:

  rq        write examples/<name>.rq next to each .ttl: the query as it is,
            ready for curl (--data-urlencode query@examples/<name>.rq)
  check     every .ttl parses and holds one example, its query parses with
            rdflib, and its .rq is up to date (exit 1 otherwise)
  live      run every query on its schema:target and report rows and seconds,
            against snorql:expect and a time limit (default 60 s)
  combine   collection.ttl, categories.ttl, contributors.ttl and all examples
            in one Turtle file, to load into the endpoint's examples graph

It reads only examples/ and the three files at the root, so generated data
(aopwikirdf/, versions/, the aopwiki-rdf submodule) does not get in the way.
Needs rdflib.
"""

import argparse
import json
import pathlib
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from rdflib import Graph, Namespace
from rdflib.namespace import DCTERMS, RDF, RDFS

ROOT = pathlib.Path(__file__).resolve().parent.parent
EXAMPLES = ROOT / "examples"
SUPPORT = ["collection.ttl", "categories.ttl", "contributors.ttl"]

SH = Namespace("http://www.w3.org/ns/shacl#")
SCHEMA = Namespace("https://schema.org/")
SNORQL = Namespace("https://w3id.org/snorql/ns#")


class Example:
    def __init__(self, path):
        self.path = path
        self.graph = Graph().parse(path, format="turtle")
        subjects = set(self.graph.subjects(RDF.type, SH.SPARQLExecutable))
        if len(subjects) != 1:
            raise ValueError(f"{self.rel}: needs exactly one sh:SPARQLExecutable, found {len(subjects)}")
        self.iri = subjects.pop()
        g = self.graph
        self.id = str(g.value(self.iri, DCTERMS.identifier))
        self.label = str(g.value(self.iri, RDFS.label))
        self.version = str(g.value(self.iri, SCHEMA.version))
        self.target = str(g.value(self.iri, SCHEMA.target))
        query = g.value(self.iri, SH.select)
        if query is None:
            raise ValueError(f"{self.rel}: no sh:select")
        self.query = str(query)
        expect = g.value(self.iri, SNORQL.expect)
        minimum = g.value(expect, SNORQL.minResults) if expect is not None else None
        self.min_results = int(minimum) if minimum is not None else 1

    @property
    def rel(self):
        return self.path.relative_to(ROOT).as_posix()

    @property
    def rq_path(self):
        return self.path.with_suffix(".rq")

    def rq_text(self):
        header = [
            f"# {self.id} version {self.version}: {self.label}",
            f"# {self.iri}",
            f"# Endpoint: {self.target}",
            f"# Generated from {self.rel} by scripts/examples.py rq; edit the .ttl, not this file.",
        ]
        return "\n".join(header) + "\n\n" + self.query.rstrip("\n") + "\n"


def load_examples():
    return sorted((Example(p) for p in EXAMPLES.glob("*.ttl")), key=lambda e: e.id)


def cmd_rq(_args):
    for e in load_examples():
        e.rq_path.write_text(e.rq_text(), encoding="utf-8")
        print(f"wrote {e.rq_path.relative_to(ROOT)}")
    return 0


def cmd_check(_args):
    from rdflib.plugins.sparql import prepareQuery

    errors = []
    for name in SUPPORT:
        try:
            Graph().parse(ROOT / name, format="turtle")
        except Exception as e:  # noqa: BLE001 - report every parse problem
            errors.append(f"{name}: {e}")
    try:
        examples = load_examples()
    except Exception as e:  # noqa: BLE001
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    ids = {}
    for e in examples:
        if e.id in ids:
            errors.append(f"{e.rel}: identifier {e.id} is also used in {ids[e.id]}")
        ids[e.id] = e.rel
        try:
            prepareQuery(e.query)
        except Exception as ex:  # noqa: BLE001
            errors.append(f"{e.rel}: query does not parse: {str(ex).splitlines()[0]}")
        if not e.rq_path.exists() or e.rq_path.read_text(encoding="utf-8") != e.rq_text():
            errors.append(f"{e.rq_path.relative_to(ROOT)} is missing or out of date: run scripts/examples.py rq")
    stray = sorted(p.relative_to(ROOT).as_posix() for p in EXAMPLES.glob("*.rq")
                   if not p.with_suffix(".ttl").exists())
    errors += [f"{p}: no .ttl next to it" for p in stray]
    for err in errors:
        print(f"ERROR: {err}", file=sys.stderr)
    print(f"{len(examples)} examples checked, {len(errors)} problems")
    return 1 if errors else 0


def run_query(endpoint, query, timeout):
    data = urllib.parse.urlencode({"query": query}).encode()
    req = urllib.request.Request(endpoint, data=data, headers={
        "Accept": "application/sparql-results+json",
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": "aopwiki-multiversion-examples"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return len(json.loads(r.read().decode("utf-8"))["results"]["bindings"])


def cmd_live(args):
    failed = 0
    print("| ID | Example | Rows | Time | Status |\n|---|---|---|---|---|")
    for e in load_examples():
        if args.only and e.id not in args.only:
            continue
        endpoint = args.endpoint or e.target
        start = time.monotonic()
        try:
            rows, note = run_query(endpoint, e.query, args.timeout), ""
        except (urllib.error.URLError, OSError, ValueError, KeyError) as ex:
            rows, note = None, str(ex)[:120]
        secs = time.monotonic() - start
        ok = rows is not None and rows >= e.min_results and secs < args.max_seconds
        failed += not ok
        print(f"| {e.id} | {e.label} | {'' if rows is None else rows} | {secs:.1f} s | "
              f"{'ok' if ok else 'FAIL'} {note} |".rstrip())
    return 1 if failed else 0


def cmd_combine(args):
    g = Graph()
    for name in SUPPORT:
        g.parse(ROOT / name, format="turtle")
    for e in load_examples():
        g += e.graph
    for prefix, ns in [("sh", SH), ("schema", SCHEMA), ("snorql", SNORQL),
                       ("param", Namespace("https://w3id.org/snorql/param#")),
                       ("aopmv", Namespace("https://aopwiki-multirdf.vhp4safety.nl/.well-known/sparql-examples/")),
                       ("mvcat", Namespace("https://aopwiki-multirdf.vhp4safety.nl/.well-known/sparql-examples/category/"))]:
        g.bind(prefix, ns)
    pathlib.Path(args.out).write_text(g.serialize(format="turtle"), encoding="utf-8")
    print(f"wrote {args.out} ({len(g)} triples)")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("rq", help="write the .rq file of every example")
    sub.add_parser("check", help="parse every example and its query; .rq files up to date")
    lv = sub.add_parser("live", help="run every example on its endpoint")
    lv.add_argument("--only", nargs="*", help="identifiers to run (default: all)")
    lv.add_argument("--endpoint", help="run against this endpoint instead of schema:target")
    lv.add_argument("--timeout", type=int, default=70, help="seconds before a query is given up (default 70)")
    lv.add_argument("--max-seconds", type=float, default=60, help="slower than this fails (default 60)")
    cb = sub.add_parser("combine", help="write all examples into one Turtle file")
    cb.add_argument("--out", required=True, help="output file")
    args = ap.parse_args(argv)
    return {"rq": cmd_rq, "check": cmd_check, "live": cmd_live, "combine": cmd_combine}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
