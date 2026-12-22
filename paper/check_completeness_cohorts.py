"""Annotation completeness: matched cohort, decomposition and robustness; plus denominators for key event reuse and AOP linkage.
Reads property_labels.csv of dashboard v2.2 from GitHub, and the live endpoint. Usage: python3 check_completeness_cohorts.py"""
import csv,io,collections,urllib.request
from sparql_q import q
A,B='2020-01-01','2026-10-01'; FIRST='2018-04-01'
O='http://aopkb.org/aop_ontology#'; T='http://ncicb.nci.nih.gov/xml/owl/EVS/Thesaurus.owl#'
CLS={'AOP':O+'AdverseOutcomePathway','KE':O+'KeyEvent','KER':O+'KeyEventRelationship','Stressor':T+'C54571'}
G=lambda v:f"GRAPH <http://aopwiki.org/graph/{v}>"
F="FILTER(STRSTARTS(STR(?g),'http://aopwiki.org/graph/'))"
rows=list(csv.DictReader(io.StringIO(urllib.request.urlopen('https://raw.githubusercontent.com/marvinm2/AOP-Wiki-RDF-dashboard/v2.2/property_labels.csv',timeout=60).read().decode()))); lab={r['uri']:r['label'] for r in rows}
# Not in the AOP export in the same form in both releases (fields first exported 2022-07-01 and 2024-04-01; status fed by two fields before 2024-04-01)
CHANGED={'Taxonomic Applicability','License','OECD Status'}

def report(tag,opt,a,b):
    k=len(opt); mean=lambda d,ids:100*sum(len(d[x]&opt) for x in ids)/(k*len(ids)) if ids else float('nan')
    both,new,gone=a.keys()&b.keys(),b.keys()-a.keys(),a.keys()-b.keys()
    mA,mB,c0,c1,n1=mean(a,a),mean(b,b),mean(a,both),mean(b,both),mean(b,new); w=len(both)/len(b)
    up=sum(len(b[x]&opt)>len(a[x]&opt) for x in both); dn=sum(len(b[x]&opt)<len(a[x]&opt) for x in both)
    print(f"  {tag} ({k} properties): all {mA:.3f} -> {mB:.3f} | in both n={len(both)} {c0:.3f} -> {c1:.3f} (up {up}, down {dn}) | added n={len(new)} {n1:.3f} | removed n={len(gone)}")
    print(f"     change {mB-mA:+.2f} = existing {w*(c1-c0):+.2f} + added {(1-w)*(n1-mA):+.2f} + removed {w*(c0-mA):+.2f}")

for e,c in CLS.items():
    listed={r['uri'] for r in rows if e in r['applies_to'].split('|')}
    tot={g[-10:]:int(n) for g,n in q(f"SELECT ?g (COUNT(DISTINCT ?x) AS ?n) WHERE {{ GRAPH ?g {{ ?x a <{c}> }} {F} }} GROUP BY ?g")}
    cnt={(g[-10:],p):int(n) for g,p,n in q(f"SELECT ?g ?p (COUNT(DISTINCT ?x) AS ?n) WHERE {{ GRAPH ?g {{ ?x a <{c}> ; ?p ?o }} {F} }} GROUP BY ?g ?p") if p in listed}
    opt={p for p in listed if all(cnt.get((g,p),0)<tot[g] for g in tot)}   # same rule as plot_entity_completeness_trends
    D={}
    for v in (A,B):
        D[v]={x:set() for x, in q(f"SELECT DISTINCT ?x WHERE {{ {G(v)} {{ ?x a <{c}> }} }}")}
        for x,p in q(f"SELECT DISTINCT ?x ?p WHERE {{ {G(v)} {{ ?x a <{c}> ; ?p ?o . FILTER(?p IN (<{'>,<'.join(sorted(opt))}>)) }} }}"): D[v][x].add(p)
    print(f"{e}: {len(listed)} listed, {len(opt)} optional, {len(tot)} releases")
    report('all optional',opt,D[A],D[B])
    if e=='AOP': report('without the fields that changed in the export',{p for p in opt if lab[p] not in CHANGED},D[A],D[B])
    if e=='KE': report('biological event counted once',{p for p in opt if lab[p] not in('Biological Action','Biological Process','Biological Object')},D[A],D[B])
    for p in sorted(opt,key=lambda p:-abs(cnt.get((B,p),0)/tot[B]-cnt.get((A,p),0)/tot[A])):
        x,y=(100*cnt.get((v,p),0)/tot[v] for v in (A,B)); z=sum((g,p) not in cnt for g in tot)
        print(f"     {lab[p]:32s} {x:5.1f} -> {y:5.1f}  contributes {(y-x)/len(opt):+.2f}{f'  (absent from {z} releases)' if z else ''}")

    if e=='AOP':
        four=[p for p in listed if lab[p] in('Title','Abstract','Has Key Event','Has Adverse Outcome')]
        print('   disclosed 4-property query:',[(v,round(100*sum(cnt[(v,p)] for p in four)/(4*tot[v]),1)) for v in (A,B)])
for v in (FIRST,B):
    aops={a:set() for a, in q(f"SELECT DISTINCT ?a WHERE {{ {G(v)} {{ ?a a <{CLS['AOP']}> }} }}")}; n=int(q(f"SELECT (COUNT(DISTINCT ?k) AS ?n) WHERE {{ {G(v)} {{ ?k a <{CLS['KE']}> }} }}")[0][0])
    by=collections.defaultdict(set)
    for a,k in q(f"SELECT DISTINCT ?a ?k WHERE {{ {G(v)} {{ ?a a <{CLS['AOP']}> ; <{O}has_key_event> ?k }} }}"): aops[a].add(k); by[k].add(a)
    w=sum(map(bool,aops.values())); l=sum(any(len(by[k])>1 for k in ks) for ks in aops.values()); m=sum(len(s)>1 for s in by.values())
    print(f"{v}: key events {n} ({len(by)} in an AOP), in >1 AOP {m} = {100*m/n:.1f}% | AOPs {len(aops)}, linked {l} = {100*l/len(aops):.1f}%, of the {w} with key events {100*l/w:.1f}%")
