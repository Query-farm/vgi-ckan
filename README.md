<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Any CKAN Open-Data Portal in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-ckan/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-ckan/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-ckan/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-ckan?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/ckan/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-ckan</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[CKAN](https://ckan.org) runs thousands of open-data portals: national ones such as
data.gov.ie, open.canada.ca and data.qld.gov.au, and many city and agency sites. This worker
reads any of them through the CKAN Action API v3 (CKAN 2.9, 2.10 and 2.11). You can search
datasets and resources, list organizations, groups, tags, facets and licenses, follow recent
changes, and read DataStore tables with typed columns. Most portals need no credentials.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/ckan/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'ckan' AS ckan (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-ckan@v0.2.0 vgi-ckan-worker'
);

-- Datasets per publishing organization on the CKAN demo portal
SELECT organization, count(*) AS datasets
FROM ckan.main.datasets('https://demo.ckan.org')
GROUP BY organization
ORDER BY datasets DESC, organization;

-- Metadata of one data.gov.ie dataset
SELECT title, organization, license_id, num_resources, modified
FROM ckan.main.dataset(
  'https://data.gov.ie',
  'courts-service-purchase-orders-greater-than-20-000-2026'
);

-- Resource formats on the CKAN demo portal
SELECT format, count(*) AS resources
FROM ckan.main.resources('https://demo.ckan.org')
GROUP BY format
ORDER BY resources DESC, format;
```

## Private datasets (API tokens)

Public portals need nothing. For private datasets, create a CKAN API token (user settings →
API tokens) and store it in a `ckan` secret **scoped to the portal URL**. Create the secret
after `ATTACH`, which registers the secret type:

```sql
CREATE SECRET my_portal (TYPE ckan, API_TOKEN '...', SCOPE 'https://data.example.org');
```

The token is sent in the `Authorization` header only to URLs under that scope, and only at a
path boundary: a scope of `https://data.example.org` does not match
`https://data.example.org.evil.com`. A `ckan` secret without `SCOPE` is ignored, so a token can
never reach another portal. With a token, `datasets()` and `resources()` add
`include_private=true`. The token is redacted in `duckdb_secrets()` and is never stored in
scan state.

## Documentation

- **[Orchard: Query Any CKAN Open-Data Portal](https://query.farm/products/orchard/connectors/ckan/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/ckan/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check      # ruff, mypy, pydoclint, pytest, SQL tests over stdio/launch/http, vgi-lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
