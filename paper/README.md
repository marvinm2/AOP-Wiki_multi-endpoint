# Scripts behind the dashboard paper

These scripts compute the numbers in the AOP-Wiki RDF Dashboard paper that do not come from the dashboard itself. They only read: the public SPARQL endpoint, the AOP-Wiki XML exports, the dashboard and Zenodo. Please run them one at a time, because the endpoint is a shared production service.

| Script | In the paper |
|---|---|
| `check_xml_values_vs_rdf.py` | Validation: source XML against the named graphs, value by value, for all 35 releases |
| `check_completeness_cohorts.py` | Annotation completeness in January 2020 and October 2026, for all entities and for those in both releases; denominators for shared key events |
| `check_diff_and_cohort.py` | July against October 2026 without the dashboard code, and the AOPs of April 2018 |
| `check_shared_kes_and_changes.py` | Shared key events and linked AOPs, per release |
| `check_disclosed_queries.py` | Whether the queries shown in dashboard v2.2 return the plotted numbers |
| `check_provenance_and_timing.py` | Conversion dates and checksums per release, and the response times |
| `make_fig2_growth.py`, `make_fig4_aop_history.py` | Growth figure and AOP 138 figure |

Python 3.11 or later. Most scripts need only the standard library; also used are `networkx` (shared key events), `requests` (disclosed queries), `rdflib` (manifest) and `matplotlib` (figures). An XML export that is not in `versions/` is read from aopwiki.org.

The results in the paper are from 21 December 2026. They change if the graphs are regenerated with a newer converter (see #33).
