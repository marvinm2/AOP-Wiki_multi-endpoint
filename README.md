# AOP-Wiki Multi-Version SPARQL Endpoint

A Virtuoso-backed SPARQL endpoint that holds **every quarterly AOP-Wiki snapshot** from 2018-04-01 through the present as separately-named RDF graphs. Useful for historical comparisons, reproducibility of regulatory queries against a fixed snapshot, and trend analysis of the AOP knowledge base over time.

**Live endpoint:** [https://aopwiki-multirdf.vhp4safety.nl/sparql](https://aopwiki-multirdf.vhp4safety.nl/sparql)

Each version is loaded under a graph URI of the form `http://aopwiki.org/graph/YYYY-MM-DD`, so federated and trend queries can simply pin the `GRAPH` clause to the date of interest.

## Pipeline

```
aopwiki.org/downloads/aop-wiki-xml-YYYY-MM-DD.gz
        │ setup_versions.py
        ▼
versions/YYYY-MM-DD/aop-wiki-xml-YYYY-MM-DD.gz
        │ generate_all_rdf.py  (uses the aopwiki_rdf Python package)
        ▼
aopwikirdf/AOPWikiRDF-YYYY-MM-DD.ttl   (+ -Genes-, -Void-, -Enriched- variants)
        │ load.sh + Virtuoso (docker-compose.yml)
        ▼
Named graph http://aopwiki.org/graph/YYYY-MM-DD
```

## Quick start

```bash
# 1. Download every quarterly XML snapshot
python setup_versions.py

# 2. Convert each version to TTL (modular pipeline from the aopwiki_rdf package)
python generate_all_rdf.py

# 3. Bring up Virtuoso (defaults defined in docker-compose.yml)
cp .env.example .env  # edit DBA_PASSWORD before first start
docker compose up -d

# 4. Load every TTL into its dated named graph
./load.sh
```

## Repository layout

| File | Purpose |
|---|---|
| `setup_versions.py` | Downloads the quarterly XML snapshots into `versions/`. |
| `generate_all_rdf.py` | Batch-runs the conversion across every version. |
| `validate_rdf.py` | Standalone TTL validation gate. |
| `load.sh` | Loads each TTL into Virtuoso under its dated named graph. |
| `copy_data_files.sh` | Copies generated TTLs into the Virtuoso mount. |
| `docker-compose.yml` | Virtuoso 7 OpenSource service (4 GB mem limit, healthcheck via `wget`). |
| `aopwikirdf/` | TTL outputs per version, mounted into Virtuoso at `/database/data`. |
| `versions/` | Downloaded XML snapshots, one folder per date. |
| `test_compatibility.py` | Multi-version XML schema compatibility test. |
| `examples/` | Example SPARQL queries across versions, one `.ttl` (query + metadata) and a generated `.rq` each; see below. |
| `collection.ttl`, `categories.ttl`, `contributors.ttl` | Metadata of the example collection, read by the examples tooling. |

The conversion logic itself lives in the [`AOPWikiRDF`](https://github.com/marvinm2/AOPWikiRDF) repository (Python package `aopwiki_rdf`); this repository is the **multi-version orchestration and deployment** layer.

## Example queries

`examples/` holds example queries for questions across versions, the part of
this endpoint that is not obvious from a single release:

| ID | Example |
|---|---|
| `AOPMV001` | Releases in the endpoint, with their dates (the version catalogue) |
| `AOPMV002` | AOPs, Key Events, KERs and stressors per release |
| `AOPMV003` | AOPs added and removed between two releases |
| `AOPMV004` | Status history of an AOP |
| `AOPMV005` | Gene links of a Key Event across releases |
| `AOPMV006` | AOPs modified in a date range, across releases |

Two things to know when writing your own:

- The data of a release is in the graph `http://aopwiki.org/graph/YYYY-MM-DD`.
  A query without a `GRAPH` clause reads every graph at once (Virtuoso's default
  graph is the union of all graphs), so it mixes the releases. Use `GRAPH ?graph`
  with `FILTER(STRSTARTS(STR(?graph), "http://aopwiki.org/graph/"))` to read the
  releases side by side, or name one graph.
- The version catalogue is in the graph `http://aopwiki-multirdf.vhp4safety.nl/metadata`
  (AOPMV001). Take release dates from there: they are not always the first of the
  quarter.

Each example is a `.ttl` file with the query and its metadata, in the format of
[SIB's sparql-examples](https://github.com/sib-swiss/sparql-examples) and the same
conventions as [AOP-Wiki-Queries](https://github.com/marvinm2/AOP-Wiki-Queries)
(see its `AUTHORING.md`; identifiers here are `AOPMVnnn`, IRIs
`https://aopwiki-multirdf.vhp4safety.nl/.well-known/sparql-examples/AOPMVnnn`).
The `.rq` file next to it is the bare query, generated from the `.ttl`, to run
with curl:

```bash
curl -s https://aopwiki-multirdf.vhp4safety.nl/sparql \
  -H 'Accept: application/sparql-results+json' \
  --data-urlencode query@examples/entity-counts-per-release.rq
```

After changing an example, raise its `schema:version` and run:

```bash
python scripts/examples.py rq      # regenerate the .rq files
python scripts/examples.py check   # Turtle and SPARQL parse, .rq files current
python scripts/examples.py live    # run each query on the endpoint: rows and seconds
```

The `examples` workflow checks pull requests with the
[Snorql-UI](https://github.com/wikipathways/Snorql-UI) examples tooling (identifiers,
parameters, versions, SHACL, SIB's parser test). On each push to `master` it
publishes the `examples-index` branch, whose `sparql-examples.ttl` holds all
examples in one file. These examples are kept apart from AOP-Wiki-Queries on
purpose: that collection is shown in the production query editor and loaded
into the production endpoint.

Locally, use `scripts/examples.py` rather than running the Snorql-UI tooling from
the repository root. That tooling takes every `.ttl` outside `scripts/` and
`tests/` for an example, so in a working tree it would also read the generated
files in `aopwikirdf/` and `versions/` and those in the `aopwiki-rdf` submodule.

To load them into the endpoint, into the graph
`https://aopwiki-multirdf.vhp4safety.nl/.well-known/sparql-examples` (where tools
such as SIB's sparql-llm look for examples), clear that graph first: the examples
contain blank nodes, so loading the file twice duplicates them.

```sql
SPARQL CLEAR GRAPH <https://aopwiki-multirdf.vhp4safety.nl/.well-known/sparql-examples>;
DB.DBA.TTLP(file_to_string_output('/database/data/sparql-examples-multiversion.ttl'), '',
            'https://aopwiki-multirdf.vhp4safety.nl/.well-known/sparql-examples');
checkpoint;
```

The graph name does not start with `http://aopwiki.org/graph/`, so the dashboard,
`endpoint-health` and `scripts/add-quarter.sh` do not take it for a release. A full
rebuild (`RDF_GLOBAL_RESET`) drops it; load it again afterwards.

## Maintainers

- **Lead maintainer:** Marvin Martens — Department of Translational Genomics, Maastricht University — [ORCID 0000-0003-2230-0840](https://orcid.org/0000-0003-2230-0840)
- **Backup maintainer:** Egon Willighagen — Department of Translational Genomics, Maastricht University — [ORCID 0000-0001-7542-0286](https://orcid.org/0000-0001-7542-0286)

For questions, bug reports, and feature requests please open a [GitHub Issue](https://github.com/marvinm2/AOP-Wiki_multi-endpoint/issues).

## License

- **This repository's code** (Python pipeline, shell scripts, docker-compose configuration): MIT — see [`LICENSE`](LICENSE).
- **Served AOP-Wiki RDF dataset**: Creative Commons Attribution-ShareAlike 4.0 International (CC-BY-SA 4.0) — see the [AOPWikiRDF data licence](https://github.com/marvinm2/AOPWikiRDF/blob/master/data/LICENSE-DATA). Matches the upstream [AOP-Wiki](https://aopwiki.org/) content licence.

## Citation

If you use the AOP-Wiki RDF data served by this endpoint, or this pipeline, please cite the paper and the software DOI. See [`CITATION.cff`](CITATION.cff).

[![Software DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.21384261.svg)](https://doi.org/10.5281/zenodo.21384261)

- Paper: Martens M., Evelo C.T., Willighagen E.L. (2022). *Providing Adverse Outcome Pathways from the AOP-Wiki in a Semantic Web Format to Increase Usability and Accessibility of the Content.* Applied In Vitro Toxicology 8(1):2–13. [doi:10.1089/aivt.2021.0010](https://doi.org/10.1089/aivt.2021.0010)
- Software (this pipeline, concept DOI): [10.5281/zenodo.21384261](https://doi.org/10.5281/zenodo.21384261)
