---
search:
  exclude: true
---

# Non-PMC figure and supplementary file discovery and quality signals

Research for `liuhlab/liulab-paper#3`. This note builds on the PMC S3 size distribution, author-manuscript checks, and publisher bot-block survey in `liulab-data` (`docs/research/paper-supplements.md`) and its PMC bucket sync code (`src/labdata/papers/pmc.py`). It does not repeat those probes.

Every factual claim carries an evidence class: **measured** (direct live probe against a public API, bucket, or file without credentials), **read** (stated by the cited primary doc or source code), or **inferred** (reasoning from measured or read facts). Licences and terms of use are out of scope.

## Answer

- **PMC JATS XML declares missing author-manuscript assets that `pmc.py` drops.** In author manuscript `PMC3032599`, the JATS XML declares 7 figures and 2 supplements, while S3 holds only `.json`, `.txt`, and `.xml`. Both figures and supplements are absent from S3 (measured). `pmc.py` iterates only over S3 listings, so it emits no `declared_unavailable` rows, misses standalone `<media>` supplements (`PMC4242493`), and mixes `<ext-link>` GEO accessions into supplement hrefs (`PMC6965328`) (measured).
- **Scriptable non-PMC metadata and file routes exist for eLife, PLOS, bioRxiv/medRxiv, Nature, and data repositories.** Contrary to the web HTML 406 seen earlier, eLife's REST API (`api.elifesciences.org`), IIIF server, CDN, and GitHub XML repo all serve HTTP 200 with native TIFF dimensions and supplement links (measured). PLOS serves direct JATS XML, original TIFF figures, and supplements by DOI (measured). bioRxiv's API returns `.source.xml` JATS links (measured, rate-limited). DataCite (`IsSupplementTo`), Figshare (`resource_doi`), Zenodo (`related.identifier`), and Dryad (`/api/v2/search`) expose repository-hosted supplements with per-file sizes and checksums (measured).
- **OpenAlex `.grobid-xml` captures main figures and tables but has no bounding-box coordinates and no supplement tags.** Reading OpenAlex's production parser (`ourresearch/openalex-grobid`) confirms it runs GROBID 0.9.1 with a table patch and does not pass `teiCoordinates` (read). Use `.grobid-xml` for expected main-figure and table captions, never for PDF cropping.
- **PDF extraction yields a logical inventory, not a 1:1 file count.** Combining caption-start anchors with range-expanding citation regexes in PyMuPDF or `pdfplumber` recovers main figures and cited supplements, while a narrow LLM pass helps only on prose-listed unnumbered files (inferred). Papers routinely bundle 7 to 14 cited supplementary items into 1 to 3 physical files (measured on `PMC5325677` and `PMC11701262`).
- **Standalone PMC S3 figures are often lower resolution than the PDF, and DPI headers lie.** `PMC5325677`'s S3 JPEG is 654 x 924 px at 150 DPI, whereas its PDF embeds the same figure at 1,308 x 1,848 px and 300 effective DPI (measured). `PMC11701262`'s `gr1.jpg` is 733 x 848 px despite a 500 DPI JFIF header, and PyMuPDF reports `xres=96` for every 300-DPI embedded image (measured). Gate standalone rasters on pixel dimensions and PDF images on computed effective DPI (`pixel_width / (bbox_width_pt / 72)`).
- **Composite vector-plus-raster PDF figures cannot be extracted as raw XObjects.** `PMC11701262.1.pdf` has up to 8,844 vector drawings on one page plus 43 small raster sub-panels (measured). Check `page.get_drawings()` and text overlap inside a figure bbox; render composite regions at 300 DPI instead of saving raw sub-images (inferred).
- **Verify supplements by magic bytes, container structure, and Range-indexed inspection for >10 MB files.** Publisher servers return `application/octet-stream` for `.xlsx` (`static-content.springer.com`) and HTTP 200 XML error payloads instead of ZIPs (`Europe PMC`) (measured). On servers supporting `Accept-Ranges: bytes` (PMC S3 and Springer Nature ESM), two tail Range requests inspect a 21.6 MB ZIP's contents in 65.6 KB transferred, enabling cheap pre-checks for priority papers (measured).

## 1. Figure and supplement declarations outside PMC S3

### PMC JATS XML declarations and current parser gaps

The NISO JATS Archiving Tag Suite splits figure and supplement pointers across several elements (read, [JATS 1.3][jats-13], [fig-group][jats-fig-group], [alternatives][jats-alt], [media][jats-media]):

| JATS element | Role | File pointer attribute | Class |
| --- | --- | --- | --- |
| `<fig>` and `<fig-group>` | Main, extended, or grouped figures with `<label>` and `<caption>` | Child `<graphic xlink:href>` or `<alternatives>` | read |
| `<alternatives>` | Multiple formats or resolutions of one figure or table | Multiple child `<graphic>` or `<media>` | read |
| `<table-wrap>` | Structured or graphic tables | Optional child `<graphic xlink:href>` | read |
| `<supplementary-material>` | Block-level supplement metadata (`content-type`, `mimetype`, `mime-subtype`) | Own `xlink:href`, or child `<media>` / `<graphic>` | read |
| `<inline-supplementary-material>` | Inline supplement link in body prose | Own `xlink:href` | read |
| `<media>` | Standalone media object (sometimes used without `<supplementary-material>`) | Own `xlink:href`, `mimetype`, `mime-subtype` | read, measured |
| `<ext-link>` | External URL or database accession (often mixed inside `<supplementary-material>`) | `xlink:href`, `ext-link-type` | read, measured |

Probing seven PMC articles in `s3://pmc-oa-opendata` exposes three concrete gaps in `labdata/papers/pmc.py`:

| Article | Type | S3 contents | JATS XML declarations | Gap exposed | Class |
| --- | --- | --- | --- | --- | --- |
| `PMC3032599` | Author manuscript | 3 core files only (`.json`, `.txt`, `.xml`) | 7 `<fig>` (`nihms196477f1.jpg`..`f7.jpg`) and 2 `<supplementary-material>` (`NIHMS196477-supplement-01.doc`, `-02.xls`) | Both figures and supplements are absent from S3; `pmc.py` loops over S3 keys and emits 0 rows for declared assets. | measured |
| `PMC3848608` | Author manuscript | `.json`, `.txt`, `.xml`, `.pdf`, 6 figure `.jpg` | 6 `<fig>`, 0 `<supplementary-material>` | Older author manuscripts can carry PDF and figures in S3. | measured |
| `PMC5325677` | Author manuscript | Core 4 files, 7 figure `.jpg`, 3 supplement files | 7 `<fig>`, 3 `<supplementary-material>` | Complete author manuscript in S3. | measured |
| `PMC4242493` | OA article | 14 objects including 3 supplement files | 0 `<supplementary-material>`, 3 standalone `<media>` | `pmc.py` reads supplement labels only from `<supplementary-material>`, missing standalone `<media>` metadata. | measured |
| `PMC6965328` | OA article | 14 objects (`Image_1.TIF`, `Table_1.XLSX`, etc.) | 15 `<supplementary-material>`: `SM3` holds only `<ext-link>` GEO IDs (`GSE39582`, `GSE78220`); 11 labels share `Table_1.XLSX` | `pmc.py` scans every descendant with `xlink:href`, polluting supplement hrefs with database accessions unless `<ext-link>` is separated. | measured |
| `PMC10820737` | OA article | 13 objects | 1 `<supplementary-material>` (`develop-151-202236_review_history.pdf`) | Peer-review histories appear as `<supplementary-material>` and carry no research data. | measured |
| `PMC11701262` | OA article | 29 objects (core 4, 8 figures, 17 `mmc` files) | 8 `<fig>` (7 main + graphical abstract `fx1.jpg`), 17 `<supplementary-material>` | Clean 1:1 match between XML declarations and S3 objects. | measured |

To track missing author-manuscript assets cleanly, the JATS parser must emit a `declared_unavailable` catalog row for every `<fig><graphic>`, `<supplementary-material><media>`, and standalone `<media>` whose filename is absent from the S3 listing, while excluding `<ext-link>` elements that carry database accessions rather than files (inferred).

### Europe PMC REST API

Europe PMC exposes article flags, full-text XML, and bundled supplements under `https://www.ebi.ac.uk/europepmc/webservices/rest/` (read, [Europe PMC REST][epmc-rest]):

| Endpoint / field | Behavior on OA (`PMC11701262`) | Behavior on author manuscript (`PMC3032599`) | Class |
| --- | --- | --- | --- |
| `search?query=PMCID:<id>&format=json&resultType=core` | Returns `isOpenAccess: "Y"`, `hasPDF: "Y"`, `hasSuppl: "Y"`, `hasLabsLinks: "Y"`, `fullTextUrlList`. | Returns `isOpenAccess: "N"`, `hasPDF: "Y"`, `hasSuppl: "Y"`, `fullTextUrlList` with free Europe PMC HTML and `?pdf=render` URLs. | measured |
| `/{PMCID}/fullTextXML` | HTTP 200, `application/xml` (264 KB JATS XML). | HTTP 500 JSON `Internal Server Error`. | measured |
| `/{PMCID}/supplementaryFiles` | Streams a ZIP of all supplements; `HEAD` timed out/failed on probe, no pre-download file manifest or size list. | HTTP **200** with `Content-Type: application/xml` containing `<ns4:errorBean><errCode>0</errCode><errMsg>Article with id PMC3032599 is not open access...` | measured |

Europe PMC adds no figure or supplement files beyond the PMC S3 bucket for OA articles, and fails on author-manuscript XML and supplements (inferred). Its search `hasSuppl` flag is useful as a boolean check for PMC papers outside the S3 bucket, and its HTTP 200 XML error body on `supplementaryFiles` demonstrates why HTTP status alone cannot validate a download (inferred).

### Crossref, DataCite, and external data repositories

Publishers rarely deposit supplement links in Crossref, whereas external repositories (Figshare, Zenodo, Dryad) register DataCite DOIs pointing back to the paper DOI via `IsSupplementTo` (read, [Crossref REST][crossref-docs], [DataCite queries][datacite-docs]).

| Source | Query pattern | Measured result | Strengths and traps | Class |
| --- | --- | --- | --- | --- |
| Crossref REST | `GET https://api.crossref.org/works/{doi}` (`message.relation`) | 5 of 6 probed DOIs had `relation: None` or `{}`. `10.1038/s41586-020-2649-2` had `has-part` and `has-review`, no `is-supplemented-by`. Anonymous filter queries hit HTTP 429. | Fast single-DOI lookup when populated, but sparse for supplements. | measured |
| DataCite REST | `GET https://api.datacite.org/dois?query=relatedIdentifiers.relatedIdentifier:"{doi}" AND relatedIdentifiers.relationType:IsSupplementTo` | Unfiltered lookup on `10.1038/s41586-020-2649-2` returned 497 Zenodo records with `relationType: References`. Filtering by `IsSupplementTo` eliminates citation noise. Two of five probes timed out at 20 s. | Cross-repository reverse index (Figshare, Zenodo, Dryad); always filter `relationType` and enforce generous timeouts with retries. | measured |
| Figshare API v2 | `POST https://api.figshare.com/v2/articles/search` with `{"resource_doi": "{doi}"}`, then `GET /v2/articles/{id}/files` | `10.1371/journal.pone.0120449` returned HTTP 200 with 8 items (`10.1371/journal.pone.0120449.g001`, etc.). `/v2/collections/search` returned HTTP 200 `[]` on `10.3389/fimmu.2019.03034`. | Direct file URLs, sizes, and MD5s without auth for Figshare-hosted publisher supplements (PLOS and newer Figshare integrations) ([Figshare docs][figshare-docs]). | measured, read |
| Zenodo REST | `GET https://zenodo.org/api/records?q=related.identifier:"{doi}"` | `10.1038/s41586-020-2649-2` returned HTTP 200 with 54 matching records; each record lists `files[].key`, `size`, and `checksum`. | Filter `metadata.related_identifiers` client-side for `relation == "isSupplementTo"` because `related.identifier` matches citing records too ([Zenodo docs][zenodo-docs]). | measured, read |
| Dryad API v2 | `GET https://datadryad.org/api/v2/search?q={doi}`, then `/api/v2/datasets/{encoded_doi}/files` | Search indexes 73,740 datasets; lookup for `10.1111/1365-2656.70440` returned 1 match (`doi:10.5061/dryad.0vt4b8hg9`) with `relatedWorks` `relationship: primary_article`. | Clean JSON schema with `storageSize` and per-file endpoints ([Dryad docs][dryad-docs]). | measured, read |

### bioRxiv and medRxiv

- **Details API and JATS XML:** `GET https://api.biorxiv.org/details/{server}/{doi}/na/json` returns every preprint version with a direct `jatsxml` URL (read, [bioRxiv API][biorxiv-api]). On `10.1101/2023.06.01.543200`, fetching version 2 (`.../2023.06.01.543200.source.xml`) returned HTTP 200 (`application/xml`, 105 KB) containing 7 `<fig>`, 12 `<graphic>`, and 1 `<table-wrap>` elements, and 0 `<supplementary-material>` elements (measured). Fetching version 1 immediately beforehand returned HTTP 429 (`text/plain`, 17 B), confirming strict per-client rate limiting on `biorxiv.org` XML paths (measured).
- **Bulk TDM archive:** `s3://biorxiv-src-monthly` (US East, Requester Pays) stores every preprint as a `.meca` ZIP container with `manifest.xml` plus a `content/` directory holding the PDF, JATS XML, figure images, and author-submitted supplementary files in their original formats (read, [bioRxiv TDM][biorxiv-tdm]). For large batches of preprints, S3 avoids web rate limits at AWS transfer cost (inferred).

### Scriptable OA publisher routes

| Publisher | Scriptable entry point | Figures | Supplements | Caveats | Class |
| --- | --- | --- | --- | --- | --- |
| **eLife** | `GET https://api.elifesciences.org/articles/{id}` (and `/reviewed-preprints/{id}`), plus GitHub mirror [`elife-article-xml`][elife-gh] | JSON lists every figure's IIIF URI (`iiif.elifesciences.org`) and exact native TIFF dimensions (`4194 x 4714` on `09560`). IIIF `info.json` returns HTTP 200. | JSON `additionalFiles` and per-figure `sourceData` link directly to `cdn.elifesciences.org` (HTTP 200 on `HEAD` with `Content-Type` and `Content-Length`). | Avoid `elifesciences.org` HTML pages (HTTP 406 in `paper-supplements.md`); use `api.elifesciences.org` and GitHub XML ([eLife API][elife-api]). | measured, read |
| **PLOS** | `GET https://journals.plos.org/{journal}/article/file?id={doi}&type=manuscript` | JATS XML lists `info:doi/{doi}.g001`..`gN`. `article/figure/image?size=original&id={id}` returns `image/tiff` (76 KB on `0285012.g001`); `large`/`medium`/`inline` return downscaled `image/png`. | JATS XML lists `info:doi/{doi}.s001`..`sN`. `article/file?type=supplementary&id={id}` returns HTTP 200 on `HEAD` with exact MIME and size (22 KB `.docx` on `0285012.s001`). | Always request `size=original` for figures; `large` is a downscaled PNG. PLOS assets also mirror to Figshare. | measured |
| **Springer Nature** | Nature article HTML (`nature.com/articles/{id}`); official JATS via `api.springernature.com/openaccess/jats` (API key required, [Springer Nature Dev][sn-dev]) | HTML embeds `media.springernature.com/lw685/...` (685 x 647 px on `ncomms13176`). Replacing `lw685` with `full` returns HTTP 200 JPEG at 946 x 894 px, `Accept-Ranges: bytes`. | Static HTML lists `static-content.springer.com/esm/...` links; `HEAD` returns HTTP 200, exact `Content-Length`, and `Accept-Ranges: bytes`. | `link.springer.com` (BMC/Springer) sits behind Fastly bot challenges (`paper-supplements.md`). `static-content.springer.com` serves `.xlsx` with `Content-Type: application/octet-stream`. | measured, read |
| **Frontiers** | Article HTML (`frontiersin.org/.../full`) | HTML embeds `/files/Articles/{id}/xml-images/*.webp` and `image_m/*.jpg` behind `/api/ipx/w=1020...` resizer URLs. | Loaded client-side via `widgets.figshare.com` (`api.figshare.com/v2/collections/search`); absent from static HTML. | Figshare collection lookup returned empty on `10.3389/fimmu.2019.03034`; rely on PMC S3 for Frontiers supplements. | measured |

## 2. Extracting expected figure and supplement inventory from a main PDF

When a paper has no JATS XML (paywalled PDFs, OpenAlex host PDFs, older author manuscripts, or manually added PDFs), the store needs an expected inventory of figures and supplements so it can report what is held versus missing.

### OpenAlex `.grobid-xml` (GROBID TEI XML): what it captures and misses

Inspecting OpenAlex's production GROBID service (`ourresearch/openalex-grobid`) and upstream GROBID (`grobidOrg/grobid`) settles exact capabilities (read, [openalex-grobid `grobid.py`][oa-grobid-py], [table patch README][oa-grobid-patch], [GROBID `Figure.java`][grobid-fig], [GROBID `TEIFormatter.java`][grobid-tei], [GROBID coordinates docs][grobid-coords]):

| Aspect | OpenAlex `.grobid-xml` behavior | Class | Source |
| --- | --- | --- | --- |
| Parser version and patch | Runs `grobid/grobid:0.9.1-full` with a custom `Table.java` patch allowing title-only tables without a separate legend (raised table recall on 26 PLOS ONE papers from 22/111 to 109/111). | read | [table patch README][oa-grobid-patch] |
| Request parameters | Sends only `segmentSentences=1`, `includeRawCitations=1`, `includeRawAffiliations=1`. **Does not send `teiCoordinates`.** | read | [`grobid.py`][oa-grobid-py] |
| Input limits | Caps PDFs at 150 MB (`MAX_FILE_SIZE_IN_MB = 150`), rejects non-PDFs (`file[:4] != b"%PDF"`), and returns 422 on scanned/image-only PDFs where GROBID answers 204. | read | [`grobid.py`][oa-grobid-py] |
| Figures captured | Emits `<figure xml:id="fig_N">` with `<head>`, `<label>`, and `<figDesc>`, plus in-text `<ref type="figure">` markers. | read | [`Figure.java`][grobid-fig] |
| Tables captured | Emits `<figure type="table">` with `<head>`, `<label>`, `<figDesc>`, and `<table>` cell rows, plus `<ref type="table">`. | read | [`TEIFormatter.java`][grobid-tei] |
| Bounding boxes (`@coords`) | **Absent** in OpenAlex `.grobid-xml` because `teiCoordinates` is off. Cropping figures from a PDF requires either local GROBID with `teiCoordinates=figure` or PyMuPDF/`pdfplumber`. | read, inferred | [`grobid.py`][oa-grobid-py], [GROBID coords][grobid-coords] |
| Supplementary files | **No `<supplementary-material>` tag exists in GROBID's TEI output.** External supplements mentioned in prose remain unstructured text inside `<p>`. Bundled supplementary figures or tables at the back of a PDF land in `<div type="annex">` as `<figure>` / `<figure type="table">` or fall back to `<p>`. | read | [`TEIFormatter.java`][grobid-tei], [`Figure.java`][grobid-fig] |

Bottom line (inferred): when OpenAlex already provides `.grobid-xml` (at $0.01 per file, per `liulab-data`'s OpenAlex note), parse `<figure>` (excluding `type="table"`) for main-figure labels and captions, and scan `<p>` and `<div type="annex">` for supplementary mentions. Do not pay for `.grobid-xml` solely to extract coordinates or supplement catalogs; a local PDF pass gives both for free.

### Deterministic PDF extraction with PyMuPDF or `pdfplumber`

Both PyMuPDF (`pymupdf` / `fitz`, [Page API][pymupdf-page]) and [`pdfplumber`][pdfplumber] expose page-ordered text blocks with font metadata, bounding boxes, embedded images, and vector paths directly from the local PDF (read).

A practical extractor needs two separate channels rather than one regex pass (inferred from the probe below):

1. **Caption-block anchor pass (high precision for in-PDF items).** Scan layout blocks (`page.get_text("dict")`) for block-initial labels matching `^(?:Figure|Fig\.?|Extended Data Fig(?:ure)?\.?|Supplementary Fig(?:ure)?\.?|Table|Extended Data Table|Supplementary Table)\s+S?\d+[a-z]?[\.\:\s]` where the label span is bold or distinct from body text. This isolates real figures and tables present inside the PDF from references to other papers' figures.
2. **In-text mention pass with range expansion (high recall for external supplements).** Scan body text and "Supplementary Material" / "Data Availability" sections for supplement tokens:
   - `Supplementary` or `Supplemental` followed by `Figure`/`Fig.`, `Table`, `Data`/`Dataset`, `File`, `Note`, `Movie`/`Video`, `Methods`.
   - Shorthand prefixes: `Fig. S1`, `Figure S1`, `Table S1`, `Data S1`, `Movie S1`, `Video S1`, `Extended Data Fig. 1`, `Source Data Fig. 1`.
   - Strip trailing panel letters (`Figure S1A` -> `S1`) and expand hyphen/en-dash ranges (`Figures S1-S7` -> `S1..S7`, `Tables S1-S14` -> `S1..S14`).

Measured comparison of a naive `\b(\d+)\b` regex on two real PMC PDFs against their JATS XML ground truth shows the exact failure modes a production extractor must handle:

| Paper | JATS XML ground truth | Naive PDF text regex result | Root cause of mismatch | Class |
| --- | --- | --- | --- | --- |
| `PMC5325677` (NIHMS PDF, 22 pp.) | 7 main figures; 3 physical supplement files (`supplement-1.pdf`, `-2.pdf`, `-3.doc`) | Main figs: `1..7, 9, 10`; Supp figs: `1, 4, 9, 10`; Supp tables: `1..7` | False-positive main figures `9` and `10` leaked from supplementary/cited references without caption anchoring. The 10 supplementary figures and 7 tables were bundled into 3 physical files. | measured |
| `PMC11701262` (Cell Genomics PDF, 26 pp.) | 7 main figures (+ graphical abstract `fx1`); 17 physical `mmc` files | Main figs: `1..7`; Supp figs: `7` only; Supp tables: `1..14` | Panel letters (`Figure S1A`) broke `\b(\d+)\b` and unexpanded ranges (`Figures S1-S7`) dropped `S1..S6`. All 7 supplementary figures were bundled inside `mmc1.pdf`. | measured |

Two design rules follow directly from these measurements (inferred):

- **Separate logical items from physical files.** PDF text reveals the *logical* inventory (7 main figures, 7 supplementary figures, 14 supplementary tables), whereas publishers pack logical items many-to-one into physical downloads (`mmc1.pdf` holds 7 figures; NIHMS zips or PDFs hold mixed items). Store `expected_logical_items` separately from `held_files` so a paper with 1 bundled SI PDF is not falsely flagged as missing 6 files.
- **Keep LLM extraction narrow and span-verified.** Deterministic caption anchoring plus range-expanding regex covers numbered main figures, Extended Data, and `S1`/`Table S1` items cleanly and reproducibly. Reserve an optional LLM pass for prose-only "Supplementary Information" or "Data Availability" blocks that list unnumbered files (for example, "an Excel file of differential expression results"), requiring every emitted item to quote its verbatim source span and page number so hallucinated items fail validation.

## 3. Objective, code-verifiable quality signals

### Figure quality signals

Publisher submission standards set a clear baseline for publication-grade raster figures (read):

- **PLOS:** 300 to 600 DPI; width 789 to 2,250 px (2.63 to 7.5 in at 300 DPI), height up to 2,625 px; TIFF or EPS ([PLOS figure guidelines][plos-figs]).
- **Nature Portfolio:** 300 DPI minimum for rasters at final width (89 mm / ~1,050 px single column, 180 mm / ~2,125 px double column); vector preferred (EPS, PDF, SVG) for line art ([Nature final submission][nature-figs]).
- **Cell Press:** 300 DPI halftones, 500 DPI combined photo and line art, 1,000 DPI rasterized line art; vector PDF/EPS preferred ([Cell Press figure guidelines][cell-figs]).

Probing real standalone figures and their paired PDFs revealed three traps that naive checks miss:

| Asset | Source | Pixel size | Declared DPI / `xres` | Computed effective DPI | Format / notes | Class |
| --- | --- | --- | --- | --- | --- | --- |
| `PMC5325677.1/nihms841821f1.jpg` | PMC S3 standalone | 654 x 924 | 150 DPI (JFIF) | n/a | 108 KB JPEG, half linear resolution of the PDF copy | measured |
| `PMC5325677.1.pdf` p. 14 Figure 1 | Embedded PDF XObject | 1,308 x 1,848 | `xres=96, yres=96` (PyMuPDF) | **300 x 300 DPI** | Single full-figure raster on 313.9 x 443.5 pt bbox; median 2 drawings/page | measured |
| `PMC11701262.1/gr1.jpg` | PMC S3 standalone | 733 x 848 | 500 DPI (JFIF) | n/a | 440 KB web JPEG; JFIF header kept 500 DPI after downscaling | measured |
| `PMC11701262.1/fx1.jpg` vs PDF p. 1 | S3 vs PDF XObject | 664 x 664 (S3) vs 1,191 x 1,191 (PDF) | 300 DPI (S3) vs `xres=96` (PDF) | **300 x 300 DPI** (PDF) | PDF copy has 3.2x more pixels than standalone S3 copy | measured |
| `PMC11701262.1.pdf` p. 4 Figure 1 | Composite PDF page | 43 sub-images (e.g., 164 x 718, 197 x 318) | `xres=96` | **300 x 300 DPI** | Up to **8,844 vector drawings** on one page; raw XObjects lack axes and labels | measured |
| `ncomms13176` Fig. 1 (`lw685` vs `full`) | Nature CDN | 685 x 647 (`lw685`) vs 946 x 894 (`full`) | `None` | n/a | Both are web JPEGs (76.6 KB vs 127.0 KB) | measured |
| `elife-09560-fig1-v1.tif` | eLife IIIF API | 4,194 x 4,714 | native master | n/a | Full archival TIFF available via IIIF | measured |
| `10.1371/journal.pone.0285012.g001` | PLOS `size=original` vs `large` | `original`: TIFF (76 KB); `large`: PNG (38 KB) | n/a | n/a | `size=original` preserves print TIFF | measured |

These measurements yield four code-verifiable figure checks (inferred):

1. **Ignore declared DPI metadata and PyMuPDF `xres`/`yres`.** Compute effective DPI for every PDF image directly from `page.get_image_info(xrefs=True)` as `eff_x = width / (bbox.width / 72.0)` and `eff_y = height / (bbox.height / 72.0)`. For standalone raster files, read pixel dimensions via Pillow (`Image.open`) and gate on `max(width, height)` and `min(width, height)`, not `im.info["dpi"]`.
2. **Detect composite vector-plus-raster PDF figures before extracting XObjects.** Count vector paths (`page.get_drawings()`) and text spans intersecting the figure bounding box, and check whether multiple raster XObjects sit inside that box. A page with one large XObject and negligible overlapping drawings (`PMC5325677`) is safely extractable as a raw XObject; a page with hundreds or thousands of vector drawings or tiled/sub-panel rasters (`PMC11701262`) must be rendered from the figure bbox at 300 DPI (or saved as a cropped vector PDF) so axes, panel letters, and scale bars survive.
3. **Compare standalone S3 figures against the PDF when both exist.** When a standalone S3 JPEG has `max(w, h) < 1200` and the paper also has a PDF, check whether the PDF embeds a higher-resolution copy (300 effective DPI or vector) before declaring the S3 file the canonical figure.
4. **Classify figure quality into objective tiers:**

| Figure quality tier | Verifiable criteria | Example | Class |
| --- | --- | --- | --- |
| `high` | Vector file (`.svg`, `.eps`, or vector PDF crop), or standalone raster with `max(w, h) >= 1500 px` and `min(w, h) >= 800 px`, or PDF figure with `effective_dpi >= 250` (and vector crop rendered at >= 300 DPI if composite). | eLife IIIF TIFF (`4194 x 4714`), PLOS `size=original`, `PMC5325677` PDF XObjects (`1308 x 1848`, 300 DPI) | inferred |
| `degraded` (web preview) | Readable standalone raster with `500 <= max(w, h) < 1500 px`, or PDF raster with `120 <= effective_dpi < 250`. | `PMC5325677` S3 JPEG (`654 x 924`), `PMC11701262` S3 `gr1.jpg` (`733 x 848`), Nature `lw685` (`685 x 647`) and `full` (`946 x 894`) | inferred |
| `thumbnail_or_corrupt` | Unreadable image, `max(w, h) < 500 px` (except inline icons/equations), or `effective_dpi < 120`, or raw XObject clipped from a composite vector figure missing its labels. | Preview thumbnails, failed image downloads, unlabelled sub-panels | inferred |

### Supplementary file verification and bot-block detection

Never trust HTTP `200 OK` or the response `Content-Type` header alone. Two live probes proved both failure modes: `static-content.springer.com` served a 6 MB `.xlsx` file as `application/octet-stream`, and Europe PMC served an XML error message (`<ns4:errorBean>`) with HTTP **200** on `PMC3032599/supplementaryFiles` (measured).

Run a three-stage verifier on every downloaded supplementary file before marking it `held` (inferred from standard format specs and measured failure cases):

| Expected type | Stage 1: Magic bytes (first 16 B) | Stage 2: Container / parser check | Stage 3: Content sanity | Class |
| --- | --- | --- | --- | --- |
| `.pdf` | `%PDF-` (`25 50 44 46 2D`) within first 1024 B | Opens in `pymupdf` or `pypdf`; `page_count > 0`; not password-encrypted | Reject if single-page stub matching paywall/withdrawal boilerplate; record `chars_per_page` to flag scanned-only PDFs | read, inferred |
| `.xlsx` / `.docx` / `.pptx` | `PK\x03\x04` (`50 4B 03 04`) | Valid `zipfile.ZipFile` with `[Content_Types].xml` plus `xl/workbook.xml` (`.xlsx`) or `word/document.xml` (`.docx`) | `openpyxl` opens with `len(sheetnames) > 0` and at least one non-empty sheet (`.xlsx`) | read, inferred |
| `.xls` / `.doc` | OLE2 signature `D0 CF 11 E0 A1 B1 1A E1` (or XML/RTF for old Word/Excel exports) | Non-truncated compound stream or valid XML/RTF | Size >= 4 KB; does not start with HTML | read, inferred |
| `.zip` | `PK\x03\x04` or empty-archive `PK\x05\x06` | `zipfile.ZipFile.testzip() is None` (CRC check) | Member count > 0 | read, inferred |
| `.gz` / `.tar.gz` | `1F 8B` | Decompresses without `EOFError` / CRC error | Non-empty payload | read, inferred |
| `.csv` / `.tsv` / `.txt` | Valid UTF-8 or Latin-1 text; **no** HTML/XML error prefix | At least 2 lines and consistent delimiter count (for CSV/TSV) | Reject HTML/JS payloads | inferred |

**Disguised HTML bot-block and error-page detector:** Before running format parsers, strip leading ASCII whitespace and UTF-8 BOM, lowercase the first 4 KB, and flag any non-HTML expected file whose prefix matches `<!doctype html`, `<html`, `<head`, `<script`, `<title`, or `<?xml` (for binary targets like `.pdf`, `.xlsx`, `.zip`). Record the specific rejection reason when body text or response headers match known gates:

- Cloudflare challenge: response header `cf-mitigated: challenge` or body containing `Just a moment...` / `cdn-cgi/challenge-platform` (measured in `paper-supplements.md`).
- Fastly / Springer bot check: `/_fs-ch-` assets in a ~3 KB HTML shell (measured in `paper-supplements.md`).
- Google reCAPTCHA: `g-recaptcha` or `recaptcha/api.js` (measured on PMC web author-manuscript supplement URLs in `paper-supplements.md`).
- Europe PMC non-OA error: `<errorBean` with `is not open access` returned under HTTP 200 (measured).
- Truncation: received byte count does not match HTTP `Content-Length`, S3 listing `Size`, or expected MD5/ETag (read, `pmc.py`).

### Handling >10 MB supplementary files for priority papers

`pmc.py` caps automatic supplement downloads at `SUPPLEMENT_MAX = 10 * 2**20` (10 MB), which keeps 91% of PMC files while avoiding the 55% of bytes sitting in large zips (`paper-supplements.md`). Raising the global cap wastes storage on count matrices and raw images already in GEO, yet priority papers sometimes pack key sample tables inside a >10 MB `.zip` or `.xlsx` (inferred).

Both PMC S3 (`s3://pmc-oa-opendata`) and Springer Nature ESM (`static-content.springer.com/esm/...`) advertise `Accept-Ranges: bytes` (measured). This enables a three-step zero-waste workflow for >10 MB cataloged files:

1. **`HEAD` health check:** Confirm HTTP 200, exact `Content-Length`, `ETag`, and `Accept-Ranges: bytes` before spending bandwidth (measured).
2. **16-byte magic pre-check (`Range: bytes=0-15`):** Verify the remote file is a real ZIP (`PK\x03\x04`) or PDF (`%PDF-`) rather than a disguised HTML page before downloading (measured on `PMC11701262.1/mmc6.zip`: HTTP 206, returned `PK\x03\x04...`).
3. **Remote ZIP central-directory listing (tail Range requests):** Fetch the final 64 KB (`Range: bytes={size-65536}-{size-1}`), locate the End of Central Directory record (`PK\x05\x06`), and fetch the central directory byte range to list every member filename, compressed size, and uncompressed size without downloading the archive. Measured on 21.6 MB `PMC11701262.1/mmc6.zip` (`21,586,203 B`): transferring **65,604 bytes (0.3%)** listed its sole entry `xgen_100720_mmc06.xlsb` (21.6 MB uncompressed).
4. **Priority override:** For priority papers, allow a per-paper size override (for example, up to 100 MB with streaming MD5 verification) or fetch only the small spreadsheet members inside a Range-indexed ZIP by requesting each member's local header and compressed byte range directly (inferred).

### Recommended asset-status taxonomy

Separating quality and availability into five machine-checked states prevents silent data loss and distinguishes recoverable deferrals from true failures (inferred):

| Asset status | Meaning | Code-verifiable trigger |
| --- | --- | --- |
| `held` | Downloaded locally and passed all format, integrity, and quality checks. | Magic bytes + container parse pass; checksum matches; for figures, meets `high` tier (vector, >= 1,500 px standalone, or >= 250 effective DPI). |
| `degraded` | Downloaded and readable, but below canonical quality. | Standalone figure 500 to 1,499 px, PDF figure 120 to 249 effective DPI, scanned-only PDF with zero extractable text, or raw XObject cropped without composite vector labels. |
| `cataloged_deferred` | Confirmed remote file intentionally not downloaded under policy. | Size > `SUPPLEMENT_MAX` (10 MB) or video extension; `HEAD` / S3 listing confirms URL, size, and checksum (plus remote ZIP manifest if `.zip`). |
| `declared_unavailable` | Author or JATS XML declares the asset, but no scriptable source serves its bytes. | Present in JATS XML (`<fig>`, `<supplementary-material>`, standalone `<media>`) or PDF logical inventory, absent from PMC S3 (e.g., NIHMS author manuscripts like `PMC3032599`) and no repository/OA route holds it. |
| `lost` | Expected or linked file failed retrieval or failed integrity checks. | HTTP 404/410, bot-blocked HTML disguised as target format, HTTP 200 error XML, corrupt/truncated container, unreadable image, or `< 500 px` thumbnail only. |

## Probes

All live probes ran gently without credentials against public endpoints, reading metadata, headers, XML, small figures, Range slices, and two PMC PDFs in memory (no files written to the repo):

- **PMC S3 listings and JATS XML:** `PMC3032599`, `PMC3848608`, `PMC5325677`, `PMC4242493`, `PMC6965328`, `PMC10820737`, `PMC11701262` via `https://pmc-oa-opendata.s3.amazonaws.com/?list-type=2&prefix=<PMCID>.`.
- **Standalone figure and PDF measurements:** Pillow header/pixel inspection of `PMC11701262.1/gr1.jpg`, `PMC11701262.1/fx1.jpg`, `PMC5325677.1/nihms841821f1.jpg`, and Nature `lw685` vs `full` (`10.1038/ncomms13176`); PyMuPDF (`get_image_info`, `get_drawings`, text regex) on `PMC5325677.1.pdf` and `PMC11701262.1.pdf`; HTTP Range central-directory read on `PMC11701262.1/mmc6.zip`.
- **Europe PMC:** `search` (`resultType=core`), `fullTextXML`, and `supplementaryFiles` on `PMC3032599` and `PMC11701262`.
- **Crossref, DataCite, Figshare, Zenodo, Dryad:** `api.crossref.org/works/{doi}` and `api.datacite.org/dois` across 6 DOIs (`10.1038/ncomms13176`, `10.3389/fimmu.2019.03034`, `10.7554/eLife.101035`, `10.1371/journal.pone.0285012`, `10.1371/journal.pone.0120449`, `10.1038/s41586-020-2649-2`); Figshare `/v2/articles/search` and `/v2/collections/search`; Zenodo `/api/records`; Dryad `/api/v2/search`.
- **Preprint and OA publisher endpoints:** bioRxiv `/details/biorxiv/10.1101/2023.06.01.543200/na/json` + `.source.xml`; eLife `/articles/09560`, `/articles/82564`, `/articles/101035`, `/reviewed-preprints/101035`, IIIF `info.json`, CDN `HEAD`, and `elife-article-xml` GitHub `HEAD`; PLOS JATS XML, figure `size=original/large/medium/inline`, and supplement `HEAD` on `10.1371/journal.pone.0285012`; Nature HTML and `static-content.springer.com` `HEAD`; Frontiers HTML on `10.3389/fimmu.2019.03034`.
- **Primary source code read:** `ourresearch/openalex-grobid` (`grobid.py`, `grobid-patch/README.md`, `.github/workflows/aws.yml`) and `grobidOrg/grobid` (`Figure.java`, `TEIFormatter.java`).

## Open questions

- **Coverage of DataCite `IsSupplementTo` across the real store corpus:** Not measured at scale. Running a bounded sample of non-PMC DOIs against DataCite, Figshare, Zenodo, and Dryad will quantify actual supplement recovery rate.
- **Frontiers Figshare linkage rate:** `10.3389/fimmu.2019.03034` returned empty from Figshare `/v2/collections/search` despite loading the Figshare widget script; newer Frontiers articles may populate collections or direct blob links differently.
- **Exact OpenAlex `.grobid-xml` figure precision on biology PDFs:** Verified from source code that OpenAlex omits `teiCoordinates` and runs patched GROBID 0.9.1, but caption recall on a live OpenAlex `.grobid-xml` sample was not measured without an API key.
- **Remote ZIP Range extraction for ZIP64 archives:** The standard 22-byte EOCD parser covers archives under 4 GB; ZIP64 (>4 GB or >65,535 entries) requires handling the ZIP64 EOCD locator (`PK\x06\x07`).

[jats-13]: https://jats.nlm.nih.gov/archiving/tag-library/1.3/
[jats-fig-group]: https://jats.nlm.nih.gov/archiving/tag-library/1.3/element/fig-group.html
[jats-alt]: https://jats.nlm.nih.gov/archiving/tag-library/1.3/element/alternatives.html
[jats-media]: https://jats.nlm.nih.gov/archiving/tag-library/1.3/element/media.html
[epmc-rest]: https://europepmc.org/RestfulWebService
[crossref-docs]: https://www.crossref.org/documentation/retrieve-metadata/rest-api/
[datacite-docs]: https://support.datacite.org/docs/api-queries
[figshare-docs]: https://docs.figshare.com/
[zenodo-docs]: https://developers.zenodo.org/
[dryad-docs]: https://datadryad.org/api/v2/docs/
[biorxiv-api]: https://api.biorxiv.org/
[biorxiv-tdm]: https://www.biorxiv.org/tdm
[elife-api]: https://api.elifesciences.org/
[elife-gh]: https://github.com/elifesciences/elife-article-xml
[sn-dev]: https://dev.springernature.com/
[oa-grobid-py]: https://github.com/ourresearch/openalex-grobid/blob/main/grobid.py
[oa-grobid-patch]: https://github.com/ourresearch/openalex-grobid/blob/main/grobid-patch/README.md
[grobid-fig]: https://github.com/grobidOrg/grobid/blob/master/grobid-core/src/main/java/org/grobid/core/data/Figure.java
[grobid-tei]: https://github.com/grobidOrg/grobid/blob/master/grobid-core/src/main/java/org/grobid/core/document/TEIFormatter.java
[grobid-coords]: https://grobid.readthedocs.io/en/latest/Coordinates-in-PDF/
[pymupdf-page]: https://pymupdf.readthedocs.io/en/latest/page.html
[pdfplumber]: https://github.com/jsvine/pdfplumber
[plos-figs]: https://journals.plos.org/plosone/s/figures
[nature-figs]: https://www.nature.com/nature/for-authors/final-submission
[cell-figs]: https://www.cell.com/figureguidelines
