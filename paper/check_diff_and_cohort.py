"""Re-derive the version comparison in the paper without the dashboard code.

1. July -> October 2026 from the raw triples of the two graphs: added, removed, edited, links only, metadata only.
2. The same two releases compared in the source XML, to see whether every change in the graphs is a change in the wiki.
3. The April 2018 AOPs: how many have other key events now, and how the key events were replaced.
4. KE 1392: in how many AOPs it replaced a key event that no longer exists.
Read-only. Usage: python check_diff_and_cohort.py [path to versions/]   (a missing XML is read from aopwiki.org, in memory)
"""
import collections, glob, gzip, json, os, re, sys, urllib.parse, urllib.request
import xml.etree.ElementTree as ET
A, B = "2026-07-01", "2026-10-01"
base = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "../versions")
AO, NCI, N = "http://aopkb.org/aop_ontology#", "http://ncicb.nci.nih.gov/xml/owl/EVS/Thesaurus.owl#", "{http://www.aopkb.org/aop-xml}"
TYPES = {"AOP": (AO + "AdverseOutcomePathway", "aop"), "KE": (AO + "KeyEvent", "key-event"),
         "KER": (AO + "KeyEventRelationship", "key-event-relationship"), "Stressor": (NCI + "C54571", "stressor")}
LINKS = {"isPartOf", "C54571", "has_key_event", "has_key_event_relationship", "has_molecular_initiating_event",
         "has_adverse_outcome", "has_upstream_key_event", "has_downstream_key_event"}
META = {"modified", "created", "license", "accessRights"}
short = lambda iri: re.split(r"[#/]", iri)[-1]

def get(url, data=None):
    return urllib.request.urlopen(urllib.request.Request(url, data, {"User-Agent": "python-urllib"}), timeout=300).read()

def q(query):
    body = urllib.parse.urlencode({"query": query, "format": "application/sparql-results+json"}).encode()
    r = json.loads(get("https://aopwiki-multirdf.vhp4safety.nl/sparql", body))
    rows = [[b.get(v, {}).get("value", "") for v in r["head"]["vars"]] for b in r["results"]["bindings"]]
    assert len(rows) < 100000, "result cut off at the endpoint's row limit"
    return rows

def graph(v, cls):
    d = collections.defaultdict(lambda: collections.defaultdict(set))
    for s, p, o in q(f"SELECT ?s ?p ?o WHERE {{ GRAPH <http://aopwiki.org/graph/{v}> {{ ?s a <{cls}> ; ?p ?o }} }}"):
        d[short(s)][short(p)].add(o)
    return d

def xml(v):
    """Every entity as a list of (path, attributes, text), with the XML's own ids replaced by AOP-Wiki numbers."""
    f = [x for x in glob.glob(f"{base}/{v}/aop-wiki-xml-*") if x.endswith(".gz")]
    root = ET.fromstring(gzip.decompress(open(f[0], "rb").read() if f else get(f"https://aopwiki.org/downloads/aop-wiki-xml-{v}.gz")))
    ids = {e.get("id"): "|".join(e.findtext(N + x) or "" for x in ("source", "source-id", "name", "casrn"))
           for e in root if e.get("id") and not e.tag.endswith(("}aop", "}key-event", "}key-event-relationship", "}stressor"))}
    own = {}
    for r in root.find(N + "vendor-specific"):
        own[(r.tag, r.get("aop-wiki-id"))] = r.get("id")
        ids[r.get("id")] = r.get("aop-wiki-id")
    def flat(e, path=""):
        t = (e.text or "").strip()
        yield path, tuple(ids.get(x, x) for _, x in sorted(e.attrib.items())), ids.get(t, t)
        for c in e:
            yield from flat(c, path + "/" + c.tag.replace(N, ""))
    return {k: {ids[e.get("id")]: collections.Counter(flat(e)) for e in root.findall(N + tag)} for k, (_, tag) in TYPES.items()}, own

xa, ia = xml(A); xb, ib = xml(B)
both_ids = set(ia) & set(ib)
print(f"XML-internal ids that are the same in {A} and {B}: {sum(ia[k] == ib[k] for k in both_ids)} of {len(both_ids)}")
for k, (cls, _) in TYPES.items():
    a, b = graph(A, cls), graph(B, cls)
    changed = {s: {p for p in set(a[s]) | set(b[s]) if a[s].get(p) != b[s].get(p)} for s in set(a) & set(b)}
    changed = {s: p for s, p in changed.items() if p}
    kind = {s: "metadata only" if p <= META else "links only" if p <= META | LINKS else "edited" for s, p in changed.items()}
    inxml = {s for s in set(xa[k]) & set(xb[k]) if xa[k][s] != xb[k][s]}
    print(f"\n{k}: {len(a)} -> {len(b)}; added {len(set(b)-set(a))}, removed {len(set(a)-set(b))}, {dict(collections.Counter(kind.values()))}")
    print("   in the graphs only:", dict(collections.Counter((kind[s], "+".join(sorted(changed[s]))) for s in set(changed) - inxml)))
    print("   in the XML only:", {s: sorted({p for p, _, _ in (xa[k][s] - xb[k][s]) + (xb[k][s] - xa[k][s])}) for s in inxml - set(changed)})
    print("   edited in the graph and changed in the XML:", sum(kind[s] == "edited" and s in inxml for s in changed), "of", sum(x == "edited" for x in kind.values()))
    if k == "AOP":
        st = lambda g, s: "|".join(sorted(g[s].get("C25688", ()))) or "none"
        print("   OECD status:", dict(collections.Counter((st(a, s), st(b, s)) for s in changed if "C25688" in changed[s])))
        for s in ("221", "324", "289", "595", "622"):
            print(f"   example AOP {s} ({kind[s]}):", {p: ([x[:120] for x in sorted(a[s].get(p, set()) - b[s].get(p, set()))], [x[:120] for x in sorted(b[s].get(p, set()) - a[s].get(p, set()))]) for p in sorted(changed[s])})

print("\nApril 2018 AOPs")
P = f"PREFIX aopo: <{AO}> "
F = "FILTER(STRSTARTS(STR(?g),'http://aopwiki.org/graph/2'))"
KE = collections.defaultdict(lambda: collections.defaultdict(set)); have = collections.defaultdict(set)
for g, a, x in q(P + f"SELECT DISTINCT ?g ?a ?k WHERE {{ GRAPH <http://aopwiki.org/graph/2018-04-01> {{ ?a a aopo:AdverseOutcomePathway }} GRAPH ?g {{ ?a aopo:has_key_event ?k }} {F} }}"):
    KE[short(g)][short(a)].add(short(x))
for g, x in q(P + f"SELECT DISTINCT ?g ?k WHERE {{ GRAPH ?g {{ ?k a aopo:KeyEvent }} {F} }}"):
    have[short(g)].add(short(x))
vs = sorted(have); old, new = KE[vs[0]], KE[vs[-1]]
diff = [a for a in old if new.get(a) != old[a]]
both = [a for a in diff if old[a] - new[a] and new[a] - old[a]]
out = [(a, x) for a in both for x in old[a] - new[a]]; into = [(a, x) for a in both for x in new[a] - old[a]]
def same_release(a, x):
    i = max(i for i, v in enumerate(vs) if x in KE[v].get(a, ()))
    return bool(KE[vs[i + 1]][a] - KE[vs[i]][a])
print("with key events", len(old), "| still present", sum(a in new for a in old), "| other key events now", len(diff),
      f"({100*len(diff)/len(old):.0f}%) | added and removed", len(both))
print("of those", len(both), ": same number of key events", sum(len(old[a]) == len(new[a]) for a in both),
      "| exactly one for one", sum(len(old[a] - new[a]) == 1 == len(new[a] - old[a]) for a in both))
print("removed AOP-KE pairs", len(out), "| replaced in the same release", sum(same_release(*x) for x in out),
      "| key event no longer in the latest release", sum(x not in have[vs[-1]] for _, x in out),
      "| added pairs", len(into), "of which the key event already existed in April 2018", sum(x in have[vs[0]] for _, x in into))
print("AOPs where KE 1088 gave way to KE 1392:", sorted(a for a in both if "1088" in old[a] - new[a] and "1392" in new[a] - old[a]))

print("\nKE 1392 (Increase, Oxidative Stress)")
OX = collections.defaultdict(lambda: collections.defaultdict(set))
for g, a, x in q(P + f"SELECT DISTINCT ?g ?a ?k WHERE {{ GRAPH <http://aopwiki.org/graph/{vs[-1]}> {{ ?a aopo:has_key_event <https://identifiers.org/aop.events/1392> }} GRAPH ?g {{ ?a aopo:has_key_event ?k }} {F} }}"):
    OX[short(g)][short(a)].add(short(x))
gone = collections.Counter()
for a in OX[vs[-1]]:
    i = min(i for i, v in enumerate(vs) if "1392" in OX[v].get(a, ()))
    left = {x for x in (OX[vs[i - 1]].get(a, set()) - OX[vs[i]][a] if i else ()) if x not in have[vs[-1]]}
    gone.update([tuple(sorted(left))] if left else [])
print("AOPs with it now", len(OX[vs[-1]]), "| where it replaced a key event that no longer exists", sum(gone.values()), dict(gone))
