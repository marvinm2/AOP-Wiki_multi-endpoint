"""Provenance manifest and light benchmark for the versioned AOP-Wiki RDF endpoint. Reads only; writes nothing.

    python check_provenance_and_timing.py manifest .. > manifest.tsv      # all releases, a few minutes
    python check_provenance_and_timing.py manifest .. 2018-04-01          # only these releases
    python check_provenance_and_timing.py benchmark <checkout of AOP-Wiki-RDF-dashboard> [repeats]

manifest: per release the conversion date (pav:createdOn in the live graph), the converter commit the
pipeline repository pinned on that day (inferred from git, not recorded in the graph), SHA-256 of the
source XML, mapping files and Turtle files, and whether the distinct triples in those files equal the
live graph. The BridgeDb release is recorded nowhere, so it is not listed. Needs rdflib.
benchmark: median response time of the live queries behind three views against the same view from the
dashboard API, one request at a time. Run it from outside the cluster, not more often than needed.
"""
import gzip, hashlib, http.client, json, os, re, statistics, subprocess, sys, time, urllib.parse
from concurrent.futures import ProcessPoolExecutor

ENDPOINT, DASHBOARD = "aopwiki-multirdf.vhp4safety.nl", "aopwiki-dashboard.vhp4safety.nl"
G = "http://aopwiki.org/graph/"
DATED = f'FILTER(STRSTARTS(STR(?graph), "{G}"))'
PREFIXES = ("PREFIX aopo: <http://aopkb.org/aop_ontology#> PREFIX dc: <http://purl.org/dc/elements/1.1/> "
            "PREFIX nci: <http://ncicb.nci.nih.gov/xml/owl/EVS/Thesaurus.owl#> ")
PARTS = ("", "Enriched-", "Genes-", "Void-")
connections = {}


def request(host, path, body=None):
    """(seconds, parsed JSON) over one kept-open connection per host."""
    headers = {"User-Agent": "python-http", "Accept-Encoding": "gzip", "Accept": "application/sparql-results+json"}
    if body:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    for attempt in (1, 2):
        try:
            if host not in connections:
                connections[host] = http.client.HTTPSConnection(host, timeout=130)
                connections[host].connect()
            start = time.perf_counter()
            connections[host].request("POST" if body else "GET", path, body, headers)
            response = connections[host].getresponse()
            data = response.read()
            seconds = time.perf_counter() - start
            break
        except (http.client.HTTPException, ConnectionError):
            connections.pop(host, None)
            if attempt == 2:
                raise
    if response.status != 200:
        raise SystemExit(f"HTTP {response.status} from {host}{path}: {data[:200]}")
    if response.getheader("content-encoding") == "gzip":
        data = gzip.decompress(data)
    time.sleep(0.25)
    return seconds, json.loads(data)


def sparql(query):
    seconds, result = request(ENDPOINT, "/sparql", urllib.parse.urlencode({"query": PREFIXES + query}))
    return seconds, result["results"]["bindings"]


# --- manifest ---------------------------------------------------------------

def sha(path):
    if not os.path.exists(path):
        return "-"
    with open(path, "rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=True).stdout.strip()


def converter(setup, day):
    commit = git(setup, "rev-list", "-1", f"--before={day}T23:59:59", "HEAD")
    pinned = git(setup, "ls-tree", commit, "aopwiki-rdf").split()[2]
    return git(os.path.join(setup, "aopwiki-rdf"), "describe", "--tags", "--always", pinned) + "@" + pinned[:7]


def distinct_triples(files):
    import rdflib
    if not all(map(os.path.exists, files)):
        return None
    graph = rdflib.Graph()
    for f in files:
        graph.parse(f, format="turtle")
    return len(graph)


def manifest(setup, only=()):
    _, rows = sparql(f"""SELECT ?graph (SAMPLE(?n) AS ?triples) (GROUP_CONCAT(DISTINCT STR(?c); separator=" ") AS ?created)
      WHERE {{ {{ SELECT ?graph (COUNT(*) AS ?n) WHERE {{ GRAPH ?graph {{ ?s ?p ?o }} {DATED} }} GROUP BY ?graph }}
      OPTIONAL {{ GRAPH ?graph {{ ?f <http://purl.org/pav/createdOn> ?c }} }} }} GROUP BY ?graph ORDER BY ?graph""")
    live = {r["graph"]["value"][-10:]: (int(r["triples"]["value"]), r["created"]["value"]) for r in rows}
    print(f"{len(live)} graphs, {sum(n for n, _ in live.values())} triples", file=sys.stderr)
    releases = [r for r in live if not only or r in only]
    ttl = {r: [f"{setup}/versions/{r}/AOPWikiRDF-{p}{r}.ttl" for p in PARTS] for r in releases}
    with ProcessPoolExecutor(4) as pool:
        in_files = dict(zip(releases, pool.map(distinct_triples, [ttl[r] for r in releases])))
    print("release", "converted_on", "converter", "triples_live", "triples_files", "same", "xml_sha256", "hgnc_sha256",
          "promapping_sha256", "ttl_sha256", "enriched_sha256", "genes_sha256", "void_sha256", sep="\t")
    for r in releases:
        (n, created), f, d = live[r], in_files[r], f"{setup}/versions/{r}/"
        print(r, created, converter(setup, created.split()[-1]), n, "-" if f is None else f,
              "-" if f is None else "yes" if f == n else "NO", sha(f"{d}aop-wiki-xml-{r}.gz"),
              sha(d + "HGNCgenes.txt"), sha(d + "promapping.txt"), *map(sha, ttl[r]), sep="\t")


# --- benchmark --------------------------------------------------------------

def report(label, seconds):
    print(f"{label:58s} median {statistics.median(seconds) * 1000:6.0f} ms   "
          f"range {min(seconds) * 1000:.0f}-{max(seconds) * 1000:.0f}   n={len(seconds)}")


def benchmark(repo, repeats=5):
    def count(expr, pattern, extra=""):
        return f"SELECT ?graph (COUNT({expr}) AS ?count) WHERE {{ GRAPH ?graph {{ {pattern} }} {DATED} {extra} }} GROUP BY ?graph"
    classes = ("aopo:AdverseOutcomePathway", "aopo:KeyEvent", "aopo:KeyEventRelationship", "nci:C54571")
    newest = f"FILTER(?graph = <{G}2026-10-01>)"
    source = open(os.path.join(repo, "plots/diff_plots.py")).read()
    diff = [re.search(name + r' = """(.*?)"""', source, re.S).group(1)
            for name in ("FINGERPRINT_QUERY", "PREDICATE_QUERY", "LABEL_QUERY")]
    views = {
        "entity counts, one release (5 queries)":
            ([count("DISTINCT ?x", f"?x a {c}", newest) for c in classes]
             + [count("DISTINCT ?c", "?x a aopo:AdverseOutcomePathway ; dc:creator ?c", newest)],
             "/api/v2/data/latest_entity_counts?version=2026-10-01"),
        "entity counts, all releases (4 queries)":
            ([count("?x", f"?x a {c}") for c in classes], "/api/v2/data/aop_entity_counts_absolute"),
        "comparison July-October 2026 (6 queries)":
            ([q.replace("__GRAPH_URI__", f"<{G}{v}>") for v in ("2026-07-01", "2026-10-01") for q in diff],
             "/api/v2/data/latest_version_diff?version=2026-10-01&against=2026-07-01"),
    }
    print(time.strftime("%F %T %Z"))
    sparql("SELECT * WHERE { } LIMIT 1")
    report("round trip (empty query)", [sparql("SELECT * WHERE { } LIMIT 1")[0] for _ in range(repeats)])
    for label, (queries, path) in views.items():
        for q in queries:
            sparql(q)  # warm-up, not counted
        report("live       " + label, [sum(sparql(q)[0] for q in queries) for _ in range(repeats)])
        report("dashboard  " + label, [request(DASHBOARD, path)[0] for _ in range(repeats)])


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] not in ("manifest", "benchmark"):
        raise SystemExit(__doc__)
    if sys.argv[1] == "manifest":
        manifest(sys.argv[2], sys.argv[3:])
    else:
        benchmark(sys.argv[2], *map(int, sys.argv[3:4]))
