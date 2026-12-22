"""Do the disclosed queries return the plotted numbers? (review of 2026-12-21, point 3)
Usage: python3 check_disclosed_queries.py <checkout of AOP-Wiki-RDF-dashboard v2.2>. Reads that checkout, the live dashboard, the public
endpoint and the Zenodo plot-data record; writes nothing. About 30 small requests, one at a time."""
import collections, importlib.util, io, json, re, sys, time, zipfile
import requests

REPO = sys.argv[1].rstrip('/') + '/'
DASH, ENDPOINT = 'https://aopwiki-dashboard.vhp4safety.nl', 'https://aopwiki-multirdf.vhp4safety.nl/sparql'
ZENODO = 'https://zenodo.org/api/records/25296022'
LATEST, PREVIOUS, OLD = '2026-10-01', '2026-07-01', '2020-01-01'
S = requests.Session(); S.headers['User-Agent'] = 'python-requests'

# --- 1. what the registry plots do with their query results -----------------------------------
# direct: plotted values are cells of the query results (merged, sorted, relabelled, rows dropped)
# arithmetic: ratios, percentages, differences or means of them; processed: anything else (default)
DIRECT = '''aop_entity_counts_absolute oecd_status_distribution_absolute stressor_coverage_growth_absolute
ke_component_annotations_absolute unique_ke_components_absolute biological_process_annotations_absolute
biological_object_annotations_absolute aop_authors_absolute aop_creation_vs_modification_timeline
aop_property_presence_absolute ke_property_presence_absolute ker_property_presence_absolute
stressor_property_presence_absolute kes_by_kec_count_absolute ontology_term_growth_absolute latest_entity_counts
latest_ke_components latest_process_usage latest_object_usage latest_ontology_usage latest_ke_by_bio_level
latest_entity_by_oecd_status latest_ke_reuse latest_top_ontology_terms'''.split()
ARITHMETIC = '''oecd_status_distribution_percentage ke_mmo_coverage_absolute ke_mmo_coverage_percentage
average_components_per_aop_absolute aop_network_density ke_components_percentage_absolute
latest_aop_connectivity latest_avg_per_aop latest_aop_completeness latest_aop_completeness_by_status
latest_ke_completeness_by_status latest_ker_completeness_by_status latest_ontology_by_bio_level
latest_ke_mmo_coverage'''.split()
spec = importlib.util.spec_from_file_location('registry', REPO + 'plots/registry.py')
reg = importlib.util.module_from_spec(spec); sys.modules['registry'] = reg; spec.loader.exec_module(reg)
ids = [s.id for s in reg.SPECS]
assert set(DIRECT + ARITHMETIC) <= set(ids), 'a plot id was renamed: reclassify'
def kind(i):
    if i in DIRECT: return 'direct'
    if i in ARITHMETIC or i.endswith('_delta') or re.search(r'property_(presence_percentage|heatmap)$', i): return 'arithmetic'
    return 'processed'
print(len(ids), 'plots,', len({s.task for s in reg.SPECS}), 'views:', dict(collections.Counter(map(kind, ids))))

# --- 2. which graph the disclosed queries name ------------------------------------------------
notes = json.load(open(REPO + 'static/data/methodology_notes.json'))
def queries(n):
    n = notes[n]
    return ([q['query'] for q in n.get('queries', [])] + ([n['sparql']] if n.get('sparql') else [])
            + [q['query'] for q in n.get('additional_queries', [])])
helper = lambda q: re.match(r'\s*SELECT \?graph\s+WHERE', q)          # "identify latest graph"
newest = lambda q: re.search(r'ORDER BY DESC\(\?graph\)\s*LIMIT 1', q)
by_note = {s.note: s.kind for s in reg.SPECS}
print('snapshot notes with an unpinned data query:',
      [n for n, k in by_note.items() if k == 'snapshot' and any(newest(q) and not helper(q) for q in queries(n))])
print('trend notes whose query covers one release:',
      [n for n, k in by_note.items() if k == 'trend' and not re.search(r'GRAPH\s+\?graph\b', queries(n)[0])])

# --- 3. disclosed query against plotted data, live --------------------------------------------
def sparql(q):
    r = S.post(ENDPOINT, data={'query': q, 'format': 'application/sparql-results+json'}, timeout=120)
    r.raise_for_status(); time.sleep(.3)
    return [{k: v['value'] for k, v in b.items()} for b in r.json()['results']['bindings']]
def plot(i, **kw):
    r = S.get(f'{DASH}/api/v2/data/{i}', params=kw, timeout=110); r.raise_for_status(); time.sleep(.3); j = r.json()
    return [dict(zip(j['data'], v)) for v in zip(*j['data'].values())], [q['query'] for q in j['meta']['queries']]
def report(name, plotted, got):
    print('SAME' if plotted == got else 'DIFF', name, '| plotted', str(plotted)[:120], '| query', str(got)[:120])

p, q = plot('latest_entity_counts', version=OLD)
report(f'entity counts {OLD}, AOPs', p[0]['Count'], int(sparql(q[0])[0]['count']))
p, q = plot('latest_aop_connectivity', version=OLD)
report(f'connectivity {OLD}, connected AOPs', p[0]['Count'], int(sparql(q[1])[0]['connected_aops']))
p, q = plot('latest_ke_components')
report('KE components', [r['Count'] for r in p], [int(v) for v in sparql(q[1])[0].values()])
p, q = plot('aop_entity_counts_absolute')
report('growth, AOP series', {r['version']: r['Count'] for r in p if r['Entity'] == 'AOPs'},
       {r['graph'][-10:]: int(r['count']) for r in sparql(q[0])})
p, q = plot('aops_created_over_time')
report('AOPs created, rows with a creation date', len(p), sum('created' in r for r in sparql(q[0])))
p, q = plot('latest_entity_by_oecd_status', version='2023-01-01')
report('OECD status 2023-01-01', {(r['Entity Type'], r['OECD Status']): r['Count'] for r in p},
       {(e, r['status_label']): int(r['count']) for e, x in zip(('AOPs', 'KEs', 'KERs'), q[1:]) for r in sparql(x)})
p, q = plot('aop_property_presence_percentage')
n = {(r['graph'][-10:], r['p']): int(r['count']) for r in sparql(q[0])}
t = {r['graph'][-10:]: int(r['total']) for r in sparql(q[1])}
report('AOP property presence, after division', [round(r['percentage'], 6) for r in p],
       [round(100 * n.get((r['version'], r['uri']), 0) / t[r['version']], 6) for r in p])
p, q = plot('entity_completeness_trends')
props = len(re.findall(r'<http', q[2].split('?p IN')[1])); t = {r['graph'][-10:]: int(r['total']) for r in sparql(q[0])}
s = collections.Counter()
for r in sparql(q[2]): s[r['graph'][-10:]] += int(r['prop_count'])
report(f'mean AOP completeness {OLD}, {LATEST}',
       [round(r['avg_completeness'], 1) for v in (OLD, LATEST) for r in p if r['entity_type'] == 'AOPs' and r['version'] == v],
       [round(100 * s[v] / props / t[v], 1) for v in (OLD, LATEST)])
p, q = plot('latest_version_diff', version=LATEST, against=PREVIOUS)
ker = next(r for r in p if r['Entity Type'] == 'KERs')
a, b = ({r['entity'] for r in sparql(re.sub(r'graph/\d{4}-\d\d-\d\d', f'graph/{v}', q[0]))
         if r['type'].endswith('#KeyEventRelationship')} for v in (PREVIOUS, LATEST))
report(f'diff {PREVIOUS} to {LATEST}, KERs added and removed', [ker['Added'], ker['Removed']], [len(b - a), len(a - b)])

# --- 4. end to end: one release, one query, the archived data -----------------------------------
def zenodo(url):                                                       # throttles anonymous clients
    for _ in range(5):
        r = S.get(url, timeout=180)
        if r.status_code == 200: return r
        time.sleep(int(r.headers.get('Retry-After') or 60))
    r.raise_for_status()
p, q = plot('latest_ke_reuse_distribution', version=LATEST)
per_ke = [int(r['aop_count']) for r in sparql(q[1])]
bins = collections.Counter(str(c) if c <= 5 else '6-10' if c <= 10 else '11+' for c in per_ke)
z = zipfile.ZipFile(io.BytesIO(zenodo(f'{ZENODO}/files/aopwiki-plots-{LATEST}.zip/content').content))
csv = z.read(f'{LATEST}/latest_ke_reuse_distribution.csv').decode().splitlines()
archived = {l.split(',')[0]: int(l.split(',')[1]) for l in csv if l.endswith(LATEST) and not l.startswith('#')}
report(f'KE reuse {LATEST}, archived CSV against query', archived, {k: bins[k] for k in archived})
print('    ', sum(c > 1 for c in per_ke), 'of', len(per_ke), 'key events are in more than one AOP')
print('archived methodology.json: __GRAPH_URI__ left', z.read(f'{LATEST}/methodology.json').decode().count('__GRAPH_URI__'), 'times')
hits = zenodo(f'{ZENODO}/versions?size=25').json()['hits']['hits']
print('releases with an archived snapshot bundle:',
      sorted({m[0] for h in hits for f in h['files'] for m in [re.search(r'\d{4}-\d\d-\d\d', f['key'])] if m}))
