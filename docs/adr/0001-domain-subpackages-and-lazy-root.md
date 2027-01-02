---
search:
  exclude: true
status: accepted
---

# Organize `labpaper` into seven domain subpackages with lazy root exports

`src/labpaper/` grew to 33 flat modules (17,723 lines) with CLI definitions embedded in
domain files and eager top-level re-exports in `labpaper/__init__.py`. That pulled `typer`
and cloud dependencies into every library import and hid domain seams.

We organize the package into seven top-level subpackages (`store`, `read`, `acquire`,
`curation`, `authors`, `sync`, `cli`) plus three root primitives (`errors`, `keys`,
`links`). All Typer commands live exclusively under `cli/`. Top-level `labpaper/__init__.py`
resolves public symbols lazily via `__getattr__` so lean consumers (`seqforge`,
`liulab-lims`, `liulab-runtime`) import only the subpackages they touch. We do a clean break
without permanent flat-module shims at the old paths.

## Considered options

- **Keep permanent flat re-export shims**: avoided because shims preserve two canonical import
  paths forever during an alpha release when only one external test file
  (`seqforge/tests/conftest.py`) references a flat internal path.
- **Nest `authors/` under `curation/`**: avoided because author monitoring spans both
  automated daily and weekly polling and human dossier curation.

## Consequences

- `import labpaper` no longer pulls `typer` or `google-cloud-storage` eagerly.
- External callers using top-level `labpaper.<symbol>` continue working unchanged; callers
  that reached into removed flat paths update to the subpackage path.
