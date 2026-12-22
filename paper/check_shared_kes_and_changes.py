"""Shared key events, AOP connectivity and changes to the April 2018 AOPs, for all releases.
Source of the two examples added to the paper on 2026-12-17. Checked against the AOP-Wiki XML of 2018-04-01 and 2026-07-01."""
import json,urllib.parse,urllib.request,collections
import networkx as nx
def q(s):
    r=urllib.request.Request("https://aopwiki-multirdf.vhp4safety.nl/sparql?"+urllib.parse.urlencode({"query":"PREFIX aopo: <http://aopkb.org/aop_ontology#>\n"+s,"format":"application/sparql-results+json"}))
    return [{k:v["value"] for k,v in b.items()} for b in json.load(urllib.request.urlopen(r,timeout=120))["results"]["bindings"]]
gs=sorted(r["g"].rsplit("/",1)[-1] for r in q("SELECT DISTINCT ?g WHERE { GRAPH ?g { ?a a aopo:AdverseOutcomePathway } }") if r["g"].startswith("http://aopwiki.org/graph/2"))
print(len(gs))
D={}
for v in gs:
    G=f"GRAPH <http://aopwiki.org/graph/{v}>"
    ka={r["a"].rsplit("/",1)[-1]:set() for r in q(f"SELECT ?a WHERE {{ {G} {{ ?a a aopo:AdverseOutcomePathway }} }}")}
    for r in q(f"SELECT DISTINCT ?a ?k WHERE {{ {G} {{ ?a a aopo:AdverseOutcomePathway ; aopo:has_key_event ?k }} }}"): ka[r["a"].rsplit("/",1)[-1]].add(r["k"].rsplit("/",1)[-1])
    D[v]=ka
first=D[gs[0]]; prev=None
for v in gs:
    ka=D[v]; g=nx.Graph(); g.add_nodes_from(ka); by=collections.defaultdict(list)
    for a in ka:
        for k in ka[a]: by[k].append(a)
    for k in by: nx.add_path(g,by[k])
    big=max(map(len,nx.connected_components(g))); w=sum(bool(x) for x in ka.values())
    sh=sum(any(len(by[k])>1 for k in ka[a]) for a in ka); m=sum(len(x)>1 for x in by.values())
    step=sum(1 for a in first if prev and a in ka and prev.get(a)!=ka[a]); cum=sum(1 for a in first if ka.get(a)!=first[a])
    print(v,"AOPs",len(ka),"withKE",w,"share",sh,"big",big,f"{100*big/len(ka):.1f}% of all {100*big/w:.1f}% of withKE","KE>1",m,"/",len(by),f"{100*m/len(by):.1f}%","| 2018 cohort changed this step",step,"cum",cum,"| KE1392",len(by["1392"]),"KE1115",len(by["1115"]),"KE563",len(by["563"]),"KE360",len(by["360"]))
    prev=ka
l=D[gs[-1]]; w=[a for a in first if first[a]]
print("2018 AOPs with KEs",len(w),"present now",sum(a in l for a in w),"KE set differs",sum(l.get(a)!=first[a] for a in w),"none in 2018, some now",sum(not first[a] and bool(l.get(a)) for a in first))
print("added only",sum(first[a]<l[a] for a in w),"removed only",sum(l[a]<first[a] for a in w),"both",sum(bool(first[a]-l[a]) and bool(l[a]-first[a]) for a in w))
