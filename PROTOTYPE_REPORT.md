# Throwaway Prototype Report — Ticket #10

> **Status:** Throwaway prototype on branch `prototype/tier2-and-inventory` (do not merge into `main`).
> **Script:** `prototype_tier2_inventory.py` | **Dossiers:** `prototype_dossiers/*.yaml`
> **Question:** Stress-test the settled Tier-2 author curation schema (issue #8) and priority paper/figure/supplement inventory, quality gates, and `lost` queue (issue #9) against live public APIs on Joseph R. Ecker, Michael E. Greenberg, and Junying Yuan.

---

## Verdict

Both settled designs hold up cleanly under real API conditions, with **100% homonym recall (5/5 merged homonyms + 1/1 stolen paper)** in Part A and a **low, realistic `lost` rate (2–3 items across 12 papers, 1.1%–1.7% of logical items)** in Part B once real-world host quirks are handled. Running against live endpoints uncovered **eight concrete spec tweaks** that would have caused silent failures or false `lost` floods if implemented naively (detailed below).

---

## Part A: Tier-2 Author Curation & Homonym Stress Test (2024–2026)

### Summary Table

| Researcher | ORCID v3 Works / Employments | Included / Excluded OpenAlex IDs | Newly Spotted Homonyms (Top-15 Search) | 2024–2026 Raw Works | Dropped by Type Filter | In-Scope (`article`/`review`/`preprint`) | Guard V1 `pass` | Guard V1 `needs_review` (True Pos / False Pos) | Stolen Papers Reclaimed (`excluded_openalex_ids`) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **Joseph R. Ecker** (`0000-0001-5799-5895`) | 974 / 3 (UPenn, Salk, HHMI) | 5 / 2 | 3 | 56 | 9 (`erratum`: 2, `peer-review`: 2, `other`: 2, `retraction`: 1, `conference-abstract`: 1, `dataset`: 1) | 47 | 46 | **1** (0 TP / 1 FP: `affil_empty`) | 0 |
| **Michael E. Greenberg** (`0000-0003-1380-2160`) | 0 / 1 (HMS) | 3 / 1 | 1 | 24 | 3 (`erratum`: 2, `book-chapter`: 1) | 21 | 19 | **2** (1 TP digest / 1 FP truncated affil) | **1** (`W7255219833` on Sanofi `A5051311780`) |
| **Junying Yuan** (`0000-0003-2405-6036`) | 17 / 3 (MGH, HMS, SIOC) | 4 / 1 | 12 | 28 | 2 (`erratum`: 2) | 26 | 20 | **6** (5 TP homonyms / 1 FP `affil_empty`) | 0 |
| **Total** | — | **12 / 4** | **16** | **108** | **14 (13.0%)** | **94** | **85** | **9 (6 TP / 3 FP; 3.2% FP rate)** | **1** |

### Key Part A Findings

1. **`raw_orcid` vs `author.orcid` trap (critical):** On all 5 merged homonym papers on Junying Yuan's primary profile (`A5085141843`), OpenAlex stamps `authorship.author.orcid` with **Yuan's profile ORCID** (`0000-0003-2405-6036`), while `authorship.raw_orcid` is `null`. A sanity guard that checked `author.orcid` instead of `raw_orcid` would have missed **all 5/5 homonyms** (`W7164642826` Shanxi Cancer Hospital 2026, `W4411472399` Shanxi Cancer Hospital 2025, plus three 2024 Third Affiliated Hospital of Zhengzhou University clinical papers: `W4396553573`, `W4394934209`, `W4403987758`).
2. **Pre-override guard caught 4 previously undocumented Yuan homonyms:** Only `W7164642826` was pre-listed in `junying_yuan.yaml`'s `excluded_papers` (and its DOI had already drifted from Research Square `10.21203/rs.3.rs-9745803/v1` to *Scientific Reports* `10.1038/s41598-026-79169-8`). The affiliation + `raw_orcid` guard caught `W7164642826` **plus 4 additional uncurated homonyms** automatically with zero misses.
3. **Homonym-reclamation probe automatically caught Greenberg's stolen 2026 paper (`W7255219833`):** Polling `excluded_openalex_ids` (`A5051311780`, Sanofi homonym) for works matching the curated author's `career_timeline` lineage (`Harvard Medical School`) with `raw_orcid: null` automatically flagged `W7255219833` (*Ligand barcoding identifies LRP1 as a receptor for VGF*, `10.64898/2026.12.23.776224`) for reclamation.
4. **Truncation recovery verified live on Ecker:** Two 2026 *Cell* consortium papers had `is_authors_truncated: true` (`W4417398541`, 102 authors; `W7225916243`, 262 authors). On `W7225916243`, Ecker was **absent from the list response** (`found_in_list: False`) and recovered by the singleton `GET /works/{id}?select=authorships` call (`found_after_singleton: True`).
5. **Career move (Yuan HMS -> IRCBC/SIOC):** All 20 legitimate 2024–2026 Yuan works with affiliations resolved cleanly to `I4210112946` (SIOC) / `I4210162780` (IRCBC) without needing root CAS (`I19820366`), preventing other CAS-institute homonyms from slipping through. Guard V1 (career-wide lineage) and Guard V2 (strict year windows) agreed on 94/94 works for 2024–2026; keeping a 3–5 year grace window after `end_year` remains safer for delayed legacy collaborations (e.g., 2021–2023 HMS papers after Yuan's 2020 move).
6. **False positives on `needs_review` (3/94 = 3.2%):** All 3 false positives came from missing or stripped OpenAlex affiliation metadata:
   - `W7225916243` (Ecker, 262-author *Cell* paper): `affil_empty`.
   - `W4403186400` (Yuan, *Developmental Cell* 2024): `affil_empty`.
   - `W7213912731` (Greenberg, bioRxiv 2026): `institutions: []`, `raw_affiliation_strings: ["Department of Neurobiology"]` (institution omitted in raw preprint metadata).
   - A 4th `affil_empty` flag (`W7211867446`, Greenberg) turned out to be a **true positive** (a *Yearbook of Pediatric Endocrinology* abstract digest tagged `type: article`).
7. **ORCID v3 completeness varies wildly:** Ecker has 974 ORCID work groups, Yuan has 17, Greenberg has 0 (employments only). ORCID v3 is high-precision for career timeline seeding, not for bibliography discovery.

---

## Part B: Priority Paper/Figure/Supplement Inventory & `lost` Queue (12 Papers)

### Stratified Sample & Measured Outcomes

| Paper Key (Author / Venue) | Regime | Logical Items (Total) | `held` | `degraded` | `cataloged_deferred` | `declared_unavailable` | `lost` | Physical Files (`superseded`) | `<ext-link>` DB Accessions Excluded | Bundle PDF Expansions (M:N) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `ecker_nature_2025_oa` (Nature 2025, `PMC11798839`) | PMC OA (Main + Ext. Data + MOESM) | 33 | 33 | 0 | 0 | 0 | 0 | 31 (14) | 4 | 3 |
| `ecker_cell_2026_pmc_xml_only` (Cell 2026, `PMC13007725`) | PMC XML-only (no S3 media) | 28 | 0 | 0 | 0 | 28 | 0 | 0 (0) | 24 | 0 |
| `ecker_elife_2024` (eLife 2024, `PMC11192529`) | eLife REST/IIIF/CDN (+ S3 compare) | 13 | 13 | 0 | 0 | 0 | 0 | 16 (3) | 0 | 0 |
| `ecker_cancercell_2026_paywalled` (Cancer Cell 2026) | Paywalled (no PMC) | 1 | 0 | 0 | 0 | 0 | 1 | 1 (0) | 0 | 0 |
| `greenberg_natcomm_2025_large` (Nat Commun 2025, `PMC12370903`) | PMC OA >100 MB (154.9 MB PDF + 92.8 MB XLSX) | 19 | 18 | 0 | 1 | 0 | 0 | 16 (7) | 3 | 4 |
| `greenberg_cell_2024_nihms` (Cell 2024, `PMC11455614`) | PMC NIHMS w/ S3 media + bundle PDF | 18 | 18 | 0 | 0 | 0 | 0 | 11 (0) | 6 | 7 |
| `greenberg_neuron_2025_xml_only` (Neuron 2025, `PMC12118557`) | PMC NIHMS XML-only (no S3 media) | 6 | 0 | 0 | 0 | 6 | 0 | 0 (0) | 1 | 0 |
| `greenberg_biorxiv_2026_stolen` (bioRxiv 2026, `W7255219833`) | bioRxiv `.source.xml` -> PDF fallback* | 1* | 0* | 0 | 0 | 0* | 1* | 1* (0) | 0 | 0 |
| `yuan_natcomm_2025_bundle` (Nat Commun 2025, `PMC11846980`) | PMC OA bundled `MOESM1_ESM.pdf` | 23 | 23 | 0 | 0 | 0 | 0 | 14 (7) | 5 | 10 |
| `yuan_pnas_2025_bundle` (PNAS 2025, `PMC12184365`) | PMC OA bundled `sapp.pdf` + `sd01.xlsx` | 16 | 16 | 0 | 0 | 0 | 0 | 11 (8) | 0 | 6 |
| `yuan_plosbio_2018` (PLOS Biol 2018, `PMC6114281`) | PLOS JATS + `size=original` TIFF/PNG | 20 | 20 | 0 | 0 | 0 | 0 | 20 (0) | 1 | 0 |
| `yuan_nature_2026_paywalled` (Nature 2026) | Paywalled (no PMC) | 1 | 0 | 0 | 0 | 0 | 1 | 1 (0) | 0 | 0 |
| **Total (12 papers, paced bioRxiv = 429)** | — | **179** | **141 (78.8%)** | **0** | **1 (0.6%)** | **34 (19.0%)** | **3 (1.7%)** | **122 (39 superseded)** | **44** | **30** |

*\*bioRxiv cold-hit vs burst-hit contrast:* On the initial cold request (Run 1), `.source.xml` returned `HTTP 429 text/html` while `.full.pdf` returned `HTTP 200 application/pdf` (9.57 MB, 27 pages), yielding **8 `held` caption-anchored items** (Figures 1–6 + 2 tables) and **30 `declared_unavailable` cited-only supplementary items** (referenced in text, hosted outside `.full.pdf`). On subsequent runs (Runs 2–3), `www.biorxiv.org` rate-limited `.full.pdf` too (`HTTP 429`, 11.5 KB HTML), cleanly caught by magic-byte validation as `lost` (1 item).

### Key Part B Findings

1. **PMC S3 publisher JPGs are overwhelmingly `< 1500 px` (`degraded`) — PDF extraction and eLife IIIF are essential, not optional:**
   - Every standalone S3 JPEG on *Nature* (`722×417`–`770×1085`), *Nature Communications* (`670×1010`–`763×1011`), *PNAS*, and *eLife* (`735×286`–`800×980`) failed the `>= 1500×800` `held` gate.
   - Upgrading from the paper's own PMC S3 PDF (`>= 250` effective DPI or 300-DPI composite render, `2481×3296 px` verified on *Nature* and *Nature Communications*) and eLife IIIF `/full/full/0/default.jpg` upgraded **39 figures** from `degraded` to `held` (marking the prior S3 JPEGs `superseded`).
   - Surprisingly, NIHMS author-manuscript standalone JPEGs (`PMC11455614`, `nihms-2019959-f0002..f0007.jpg`) were **1596×2100 to 1800×2100** and passed `held` directly without PDF fallback.
   - On *Nature* OA (`PMC11798839`), **Extended Data Figures 1–9** were also embedded at print quality inside the main PDF, so PDF-based figure upgrade must cover `extended_data` in addition to `main_fig`.
2. **Many-to-many bundle linkage eliminated 30 false missing items:** Four single physical PDFs (`NIHMS2019959-supplement-1.pdf` = 7 items, `MOESM1_ESM.pdf` on `PMC11846980` = 10 items, `sapp.pdf` on `PMC12184365` = 6 items, `MOESM` on `PMC12370903` = 4 items, `PMC11798839` = 3 items) satisfied **30 logical supplementary items** via M:N mapping.
3. **100 MB priority cap + 65 KB tail HTTP `Range` ZIP central-directory check validated live:**
   - On `PMC12370903`, raising the cap from 10 MB to 100 MB rescued `MOESM3_ESM.xlsx` (**92.8 MB**) and `MOESM5_ESM.xlsx` (**56.6 MB**) while properly deferring `MOESM1_ESM.pdf` (**154.9 MB**) to `cataloged_deferred`.
   - Running a **65,536-byte tail HTTP `Range` request** on the 56.6 MB `MOESM5_ESM.xlsx` (0.12% of file size) cleanly parsed its ZIP End-of-Central-Directory and listed all **14 internal ZIP entries** (`xl/workbook.xml`, `xl/worksheets/sheet1.xml`, etc.) without downloading the file.
4. **JATS XML fixes worked cleanly:**
   - Excluding `<ext-link>` database accessions suppressed **44 non-file links** (GEO, SRA, GitHub, BICAN/BIL, PDB; 24 on a single *Cell* paper alone).
   - Emitting `declared_unavailable` for XML-only PMC S3 articles (`PMC13007725` *Cell*, `PMC12118557` *Neuron*) kept **34 publisher-restricted items** out of `lost`.
   - Note also on `PMC11455614`: `nihms-2019959-f0001.jpg` was present in S3 as an unreferenced graphical abstract (`<abstract abstract-type="graphical">`) not inside `<fig>` — worth cataloging if graphical abstracts are wanted.
5. **PLOS blocks `HTTP HEAD` with `403`, but serves `206` on `GET Range: bytes=0-1023`:** Using `HEAD` on PLOS Biology (`10.1371/journal.pbio.2005756`) falsely pushed **18/20 assets into `lost`**. Switching metadata probes to 1 KB `GET Range` (and downloading full `size=original` TIFFs, verified `2092×2595` and `2513×3378`) recovered **20/20 (`100%`) `held`**.
6. **Realistic `lost` queue stays small and actionable:** Excluding `declared_unavailable` (34 items on XML-only PMC deposits) and `cataloged_deferred` (1 file >100 MB), only **2 paywalled papers** (`Cancer Cell` 2026, `Nature` 2026 — both returning `HTTP 200 text/html` paywall pages cleanly rejected by magic-byte checks) plus **rate-limited bioRxiv** (when not yet mirrored in PMC) hit `lost`.

---

## Concrete Design Tweaks & Edge Cases Discovered for the Spec

1. **Sanity guard MUST inspect `authorship.raw_orcid`, never `authorship.author.orcid` (Issue #8):** OpenAlex inherits `author.orcid` from the merged author entity even when the paper had `raw_orcid: null`. Checking `author.orcid` breaks homonym detection completely (0/5 caught vs 5/5 caught on Yuan).
2. **Add a lightweight "homonym-reclamation" pass over `excluded_openalex_ids` (Issue #8):** Running the same career-lineage + `raw_orcid` check in reverse on `excluded_openalex_ids` costs almost nothing (one batched filter query) and automatically detects stolen papers like Greenberg's `W7255219833` on Sanofi's profile.
3. **Sub-classify `needs_review` into `affil_mismatch` vs `affil_empty` (Issue #8):** All 5 Yuan homonyms were `affil_mismatch` (explicit wrong institution), whereas 2/3 false positives (plus 1 digest duplicate) were `affil_empty`. Separating these two queues lets reviewers auto-triage or corroborate `affil_empty` via PubMed `efetch` XML / Crossref affiliations before human review.
4. **Update PMC S3 path layout & drop deprecated `www.ncbi.nlm.nih.gov/pmc/utils/oa/oa.fcgi` (Issue #9):** `www.ncbi.nlm.nih.gov/pmc/utils/oa/oa.fcgi` now returns `404`, and `s3://pmc-oa-opendata` uses per-article versioned root prefixes (`PMC<id>.<ver>/` containing `.xml`, `.pdf`, `.json`, `.txt`, and media) rather than `oa_comm/xml/all/`.
5. **Use 1 KB `GET Range` fallback when `HEAD` returns `403`/`405` (Issue #9):** PLOS returns `403` on `HEAD` while serving `206` on `GET Range: bytes=0-1023` with full `Content-Range` size and magic bytes. Treating `HEAD 403` as `lost` breaks PLOS entirely.
6. **Route bioRxiv preprints through PMC/EuropePMC first, then paced `.full.pdf` (Issue #9):** `www.biorxiv.org` aggressively returns `429 text/html` on `.source.xml` and burst `.full.pdf` requests, whereas most bioRxiv preprints by NIH-funded labs (6/8 Greenberg, 6/7 Ecker in 2024–2026) already have PMC/EuropePMC mirrors. Also ensure `detect_magic()` recognizes JATS XML starting with `<!DOCTYPE article` / `<article` (no `<?xml` prolog).
7. **Extend PDF high-DPI / 300-DPI composite figure upgrade to `extended_data` (Issue #9):** On *Nature* OA papers, Extended Data Figures 1–9 on PMC S3 are ~722 px web JPEGs (`degraded`), while the main PMC S3 PDF embeds them at print resolution.
8. **Filter DataCite `relatedIdentifiers` by `relationType == "IsSupplementTo"` + repository allowlist (Issue #9):** Unfiltered DataCite lookups for `10.1038/s41586-026-10304-1` returned 4 Worldwide Protein Data Bank (PDB) structure records — database accessions, not supplementary files.
