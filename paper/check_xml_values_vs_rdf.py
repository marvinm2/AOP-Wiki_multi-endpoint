"""Compare every AOP-Wiki release XML with its named graph on the live endpoint, value by value (not only counts).

(Needs sparql_q.py from the same folder).
For each release the values are read straight from the XML (not through the converter) and compared as sets with the graph:
entity identifiers, AOP-KE (MIEs and AOs included, as the converter does), AOP-MIE, AOP-AO, AOP-KER, upstream/downstream KE of
each KER, stressor links, biological events (process, object, action), other annotations (cell, organ, taxon, sex, life stage,
level, OECD/SAAOP status, stressor chemicals), titles, and all converted text (after removing HTML tags, compared by MD5).
XML is read from versions/, or downloaded into memory when a release is not there. Three read-only queries per release.
Known differences (2026-12-21): 'MI' process terms get a doubled prefix in the IRI (MI_MI:1139), 326 in 35 releases; the
converter drops backslashes in KER evidence text, 73 in 35 releases.
Usage: python3 check_xml_values_vs_rdf.py [YYYY-MM-DD ...]   (default: all releases in versions.txt)"""
import sys,os,gzip,re,hashlib,collections,urllib.request
import xml.etree.ElementTree as ET
from sparql_q import q  # sparql_q.py in this folder
base=os.path.join(os.path.dirname(os.path.abspath(globals().get('__file__','x'))),'../versions'); N='{http://www.aopkb.org/aop-xml}'
A='http://aopkb.org/aop_ontology#'; DC='http://purl.org/dc/elements/1.1/'; NC='http://ncicb.nci.nih.gov/xml/owl/EVS/Thesaurus.owl#'; OB='http://purl.obolibrary.org/obo/'; ED='http://edamontology.org/'
CLS={A+'AdverseOutcomePathway':'aop',A+'KeyEvent':'key-event',A+'KeyEventRelationship':'key-event-relationship',NC+'C54571':'stressor'}
PRE={'aop':'aop/','key-event':'aop.events/','key-event-relationship':'aop.relationships/','stressor':'aop.stressor/'}
LINK={A+'has_key_event':'AOP-KE',A+'has_molecular_initiating_event':'AOP-MIE',A+'has_adverse_outcome':'AOP-AO',A+'has_key_event_relationship':'AOP-KER',A+'has_upstream_key_event':'KER upstream',A+'has_downstream_key_event':'KER downstream',NC+'C54571':'stressor links',
 A+'CellTypeContext':'cell/organ',A+'OrganContext':'cell/organ','http://purl.bioontology.org/ontology/NCBITAXON/131567':'taxon',OB+'PATO_0000047':'sex',A+'LifeStageContext':'life stage',NC+'C25664':'level',NC+'C25688':'status',A+'has_chemical_entity':'stressor chemicals'}
BIO={A+'hasBiologicalEvent':'e',A+'hasProcess':'p',A+'hasObject':'o',A+'hasAction':'a'}
AOPT={'background':DC+'description','abstract':'http://purl.org/dc/terms/abstract','authors':DC+'creator','potential-applications':NC+'C25725','overall-assessment/description':NC+'C25217','overall-assessment/key-event-essentiality-summary':NC+'C48192','overall-assessment/applicability':A+'AopContext','overall-assessment/weight-of-evidence-summary':A+'has_evidence','overall-assessment/quantitative-considerations':ED+'operation_3799'}
TXT={'aop':AOPT,'key-event':{'description':DC+'description','measurement-methodology':OB+'MMO_0000000'},'stressor':{'description':DC+'description'},
 'key-event-relationship':{'description':DC+'description','weight-of-evidence/biological-plausibility':NC+'C80263','weight-of-evidence/emperical-support-linkage':ED+'data_2042','weight-of-evidence/uncertainties-or-inconsistencies':NC+'C71478'}}
def fa(e,p): return e.findall('/'.join(N+x for x in p.split('/')))
def tx(e,p): return e.findtext('/'.join(N+x for x in p.split('/')))
def kid(e): return e.get('key-event-id') or e.get('id')  # attribute renamed in the 2022-07-01 schema
def short(u): return u.replace('https://identifiers.org/','')
def back(o):  # IRI -> identifier as written in the XML; literals stay as they are
    for p,r in((NC,'NCI:'),('http://purl.org/commons/record/mesh/',''),('http://purl.bioontology.org/ontology/NCBITAXON/',''),('https://identifiers.org/cas/','')):
        if o.startswith(p): return r+o[len(p):]
    return o[len(OB):].replace('_',':',1) if o.startswith(OB) else short(o)
def md5(t):  # Virtuoso hashes stored non-ASCII text as twice-encoded UTF-8, so accept both forms
    b=t.encode(); return {hashlib.md5(b).hexdigest(),hashlib.md5(b.decode('latin1').encode()).hexdigest()}
def load(d):
    f=f'{base}/{d}/aop-wiki-xml-{d}.gz'
    if os.path.exists(f): return ET.parse(gzip.open(f)).getroot()
    r=urllib.request.Request(f'https://aopwiki.org/downloads/aop-wiki-xml-{d}.gz',headers={'User-Agent':'Mozilla/5.0'})
    return ET.fromstring(gzip.decompress(urllib.request.urlopen(r,timeout=120).read()))
def from_xml(root):
    v=root.find(N+'vendor-specific'); ref={k:{e.get('id'):PRE[k]+e.get('aop-wiki-id') for e in v.findall(f'{N}{k}-reference')} for k in PRE}
    E=collections.defaultdict(set); B=collections.Counter(); T=collections.defaultdict(set)
    src={k:{e.get('id'):tx(e,'name' if k=='biological-action' else 'source-id') for e in root.findall(N+k)} for k in('biological-process','biological-object','biological-action','taxonomy')}
    cas={e.get('id'):tx(e,'casrn') for e in root.findall(N+'chemical')}
    for k in PRE:
        for e in root.findall(N+k):
            s=ref[k][e.get('id')]; E['entities'].add((s,k))
            title=tx(e,'name' if k=='stressor' else 'title')
            if k!='key-event-relationship': T[s,'titles',DC+'title'].add(title)
            for p,u in TXT[k].items():
                if tx(e,p): T[s,'text',u].add(re.sub(r'<[^>]+>','',tx(e,p)))
            for ap in fa(e,'applicability')+fa(e,'taxonomic-applicability'):  # renamed for KERs in 2022
                E['sex']|={(s,tx(x,'sex')) for x in fa(ap,'sex')}; E['life stage']|={(s,tx(x,'life-stage')) for x in fa(ap,'life-stage')}
                E['taxon']|={(s,src['taxonomy'][x.get('taxonomy-id')]) for x in fa(ap,'taxonomy')}
            E['stressor links']|={(s,ref['stressor'][x.get('stressor-id')]) for x in fa(e,'aop-stressors/aop-stressor')+fa(e,'key-event-stressors/key-event-stressor')}
            if k=='aop':
                m,o=fa(e,'molecular-initiating-event'),fa(e,'adverse-outcome'); K=ref['key-event']
                E['AOP-MIE']|={(s,K[kid(x)]) for x in m}; E['AOP-AO']|={(s,K[kid(x)]) for x in o}; E['AOP-KE']|={(s,K[kid(x)]) for x in m+o+fa(e,'key-events/key-event')}
                E['AOP-KER']|={(s,ref['key-event-relationship'][x.get('id')]) for x in fa(e,'key-event-relationships/relationship')}
                E['status']|={(s,x.text) for x in fa(e,'status/oecd-status')+fa(e,'status/saaop-status')}
                for t in [tx(x,'evidence-supporting-chemical-initiation') for x in m]+[tx(x,'examples') for x in o]:  # the converter adds these to dc:description
                    if t: T[s,'text',DC+'description'].add(re.sub(r'<[^>]+>','',t))
            elif k=='key-event':
                E['level'].add((s,tx(e,'biological-organization-level'))); E['cell/organ']|={(s,re.sub('^UBERON_','UBERON:',tx(x,'source-id'))) for x in fa(e,'cell-term')+fa(e,'organ-term')}
                for x in fa(e,'biological-events/biological-event'): B[(s,)+tuple(src['biological-'+y].get(x.get(y+'-id')) for y in('process','object','action'))]+=1
            elif k=='key-event-relationship':
                E['KER upstream'].add((s,ref['key-event'][tx(e,'title/upstream-id')])); E['KER downstream'].add((s,ref['key-event'][tx(e,'title/downstream-id')]))
            else: E['stressor chemicals']|={(s,cas[x.get('chemical-id')]) for x in fa(e,'chemicals/chemical-initiator')}
    return E,B,T
def from_graph(d):
    G=f'GRAPH <http://aopwiki.org/graph/{d}>'; vals=lambda x:' '.join(f'<{u}>' for u in x)
    R=collections.defaultdict(set); own={}; part=collections.defaultdict(dict); T=collections.defaultdict(set)
    for s,c in q(f'SELECT DISTINCT ?s ?c WHERE {{ {G} {{ ?s a ?c . VALUES ?c {{ {vals(CLS)} }} }} }}'): R['entities'].add((short(s),CLS[c]))
    for s,p,o in q(f'SELECT ?s ?p ?o WHERE {{ {G} {{ ?s ?p ?o . VALUES ?p {{ {vals([*LINK,*BIO])} }} }} }}'):
        if p in LINK: R[LINK[p]].add((short(s),back(o)))
        elif BIO[p]=='e': own[o]=short(s)
        else: part[s][BIO[p]]=back(o)
    texts={DC+'title'}|{u for m in TXT.values() for u in m.values()}
    for s,p,h in q(f"SELECT ?s ?p (MD5(STR(?o)) AS ?h) WHERE {{ {G} {{ ?s ?p ?o . VALUES ?p {{ {vals(texts)} }} FILTER(STRSTARTS(STR(?s),'https://identifiers.org/aop')) }} }}"):
        T[short(s),'titles' if p==DC+'title' else 'text',p].add(h)
    return R,collections.Counter((s,)+tuple(part[b].get(y) for y in 'poa') for b,s in own.items()),T
if __name__=='__main__':
    ds=sys.argv[1:] or [l.strip() for l in open(base+'/../versions.txt') if l[:1].isdigit()]
    n,bad,ex=collections.Counter(),collections.Counter(),collections.defaultdict(collections.Counter)
    for d in ds:
        (E,B,T),(R,RB,RT)=from_xml(load(d)),from_graph(d); line=collections.Counter()
        for k in set(E)|set(R):
            n[k]+=len(E[k]); line[k]=len(E[k]^R[k])
            for x in E[k]^R[k]: ex[k][x]+=1
        n['biological events']+=sum(B.values()); line['biological events']=max(sum((B-RB).values()),sum((RB-B).values()))
        for x in RB-B: ex['biological events'][x]+=1
        for key in set(T)|set(RT):
            hs=[md5(t) for t in T.get(key,())]; g=RT.get(key,set()); k=key[1]; n[k]+=len(hs)
            miss=sum(not(h&g) for h in hs); extra=sum(not any(x in h for h in hs) for x in g); line[k]+=max(miss,extra)
            if miss or extra: ex[k][key[0],key[2]]+=1
        bad.update(line); print(d,'entities',len(E['entities']),'differences',{k:v for k,v in line.items() if v} or 0,flush=True)
    print(f'\n{"":20}{"in XML":>8}{"different":>12}')
    for k in sorted(n): print(f'{k:20}{n[k]:>8}{bad[k]:>12}')
    for k in ex: print(k,'distinct differences',len(ex[k]),ex[k].most_common(12))
