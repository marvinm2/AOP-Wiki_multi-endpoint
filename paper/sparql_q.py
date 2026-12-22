import sys,json,urllib.parse,urllib.request
def q(s):
    u='https://aopwiki-multirdf.vhp4safety.nl/sparql?'+urllib.parse.urlencode({'query':s,'format':'application/sparql-results+json'})
    r=json.load(urllib.request.urlopen(urllib.request.Request(u,headers={'User-Agent':'python'}),timeout=120))
    return [[b.get(v,{}).get('value','') for v in r['head']['vars']] for b in r['results']['bindings']]
if __name__=='__main__':
    for r in q(sys.stdin.read()): print(*[x.replace('http://aopwiki.org/graph/','') for x in r],sep=' | ')
