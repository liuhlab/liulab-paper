# liulab-paper

Shared paper, supplement, figure, and author store for the Liu Lab. Distribution name
**`liulab-paper`**, import name **`labpaper`**, CLI **`labpaper`**. Used by `seqforge`,
`liulab-data`, and `liulab-lims` through one Python API over immutable local releases, a
read-only `catalog.sqlite` snapshot, and a single-compactor GCS bucket.

## Architecture invariants

- **Never import `labdata`.** `labpaper` defines a narrow `LinkFeed` seam; `liulab-data`
  adapts GEO/SRA links into it.
- **Keep `[pdf]` optional and lazy.** `pymupdf` and `pillow` live only in
  `[project.optional-dependencies] pdf`, never in `[project.dependencies]`. Lazy-import them
  inside functions so lean consumers (`liulab-lims`, `liulab-runtime` `align-rna`) never pull
  `pymupdf` or `libdeflate`.
- **Single-compactor GCS model.** Producer sites write only to `inbox/<site>/<batch_id>/`
  finalized by `_READY.json`. One compactor merges ready batches into immutable
  `releases/<release_id>/` snapshots and advances `current/head.json` via `ifGenerationMatch`.
  Never run `rclone sync`; preserve the 5% (minimum 1 file) delete guard.
- **Storage and privacy.** Keep all store files in GCS or HPC storage — never Feishu Drive.
  Never read or filter by paper licenses. Never store secrets, API keys, hostnames, usernames,
  or raw SSH output in store files, tables, or commits.

## Restraint

Generalizable, lightweight, uncustomized — in that order, and ahead of thorough.

Before adding a gate, lint rule, or cap: ask whether it generalizes, count what someone must
already satisfy, and prefer narrowing to forbidding a legitimate practice. A measurement
outranks a hypothesis.

## Toolchain

- **pixi** is the only supported toolchain. Never bare pip, uv, or conda. `pyproject.toml`
  declares all dependencies, environments, and tasks; runtime dependencies are mirrored in
  `[tool.pixi.dependencies]` from `conda-forge`.
- **Python 3.13**, declared by `requires-python` and the pixi pin. Do not duplicate it in
  ruff or pyright config.
- **hatchling + hatch-vcs**. CalVer `vYYYY.M.PATCH` from the newest git tag. Never hand-edit
  a version.
- Platforms: `osx-arm64` and `linux-64`.

## Layout

```text
src/labpaper/     the package (errors, paths, keys, lock, schemas, tables, tiny, ...)
tests/            pytest suite; tests/conftest.py pre-imports heavy libraries
conftest.py       suite budget, near-timeout warning, and slow lane
docs/             published site; docs/adr/, docs/agents/, docs/research/ are agent-facing
scripts/check.sh  the gate runner
GLOSSARY.md       domain vocabulary
```

## Gates

`pixi run check` must be green before committing. It runs `check-static` (`lint`, `fmt-check`,
`typecheck`, `vale`, `markdownlint`, `conformance`) followed by `test` (`pytest`). Read to the
bottom before fixing anything. Run `pixi run docs-build` whenever docs or public docstrings
change.

Work on a branch and merge through a pull request. Open PRs as drafts and mark ready once
local checks pass and the latest commit is pushed.

Test time limits live only in `[tool.pytest.ini_options]`: `timeout = 2`, `suite_budget = 45`,
`near_timeout_share = 0.4`. Mark slower or live-API tests `@pytest.mark.slow` (`pixi run
test-slow`).

Gate traps:

- `--doctest-modules` runs every `Examples` block in `src/`. Mark offline-unsafe lines with
  `# doctest: +SKIP` (one marker per line).
- `filterwarnings = ["error"]`. Fix warnings or add a targeted, commented filter entry.
- `src/` is imported at collection time: keep optional/heavy imports inside functions.
- Typer/Rich styles `--help` dashes under `FORCE_COLOR=1`; strip ANSI before asserting help
  output.

## Writing and docstrings

Follow `docs/agents/writing.md`. `vale` caps `AGENTS.md` and `docs/agents/` at 1000 words,
`docs/adr/` at 400 words, and checks human-facing docs for jargon and reading grade <= 11.
`conformance` caps each `GLOSSARY.md` entry at 200 words.

Keep docstrings and comments short:

- A docstring states the contract (arguments, return, exceptions, and an example only if it
  earns its keep). A comment explains why a line is surprising.
- Do not record measurements, hostnames, paths, package versions, narration of obvious code,
  or change history. Pin behavior in tests, trade-offs in ADRs, terms in `GLOSSARY.md`, and
  open work in issues.

## Read next

| When | Read |
| --- | --- |
| Before changing code | `GLOSSARY.md`, then any ADR covering the area |
| Writing docs or prose | `docs/agents/writing.md` |
