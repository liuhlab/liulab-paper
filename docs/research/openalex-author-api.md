---
search:
  exclude: true
---

# OpenAlex Author API, ORCID, and disambiguation behavior

Research for [liuhlab/liulab-paper#2](https://github.com/liuhlab/liulab-paper/issues/2).
Gathered 2027-01-01 UTC. Builds on OpenAlex content pricing and daily credit rates from
`liulab-data/docs/research/openalex-downloads.md` without repeating PDF content endpoint details.

Every factual claim carries its evidence class: **measured** (live public API probe on
2027-01-01 UTC, no API key), **read** (cited primary documentation or source code), or
**inferred** (reasoning from read or measured facts).

## Summary

- **OpenAlex author profiles are derived from their works** (**read**). Nearly every field
  (`display_name_alternatives`, `affiliations`, `last_known_institutions`, `observed_orcids`,
  `works_count`) is recomputed from linked works. OpenAlex auto-merges resolve server-side with
  `200 OK` directly and expose `meta.merged_ids` in batch filters (**read**, **measured**),
  whereas user-emptied duplicates are deleted and return `404` with no redirect (**read**).
- **All three tested researchers split across multiple OpenAlex IDs, and two show cross-person
  contamination** (**measured**). Joseph Ecker spans 9 profiles (8 new 2026 works sit off his
  main claimed profile). Michael E. Greenberg spans 3 profiles and lost a 2026 Harvard
  Neurobiology paper onto a Sanofi homonym with a different ORCID. Junying Yuan spans 4
  profiles, with 3 sharing her same ORCID, while her main profile absorbed a 2026 Shanxi
  Medical University homonym paper.
- **ORCID verifies career timelines, not work completeness** (**read**, **measured**). The
  ORCID Public API (anonymous: 12 req/s, 25,000 reads/day per IP) returned accurate employment
  histories for all three researchers, but work-group counts varied wildly (974 for Ecker, 0
  for Greenberg, 17 for Yuan). Always query OpenAlex with `filter=orcid:<id>` rather than
  singleton `/authors/orcid:<id>`, which hides secondary profiles sharing that ORCID
  (**measured**).
- **Incremental sync filters are paid only** (**read**, **measured**). `from_created_date`,
  `from_updated_date`, `to_created_date`, and `to_updated_date` require a Member+ ($10,000/yr)
  or Partner ($20,000+/yr) plan and return `403 Plan upgrade required` on free keys.
- **Free-tier Tier-2 polling costs under 0.25% of one $1/day key** (**inferred**). Batching
  `authorships.author.id` (up to 100 IDs per `|` filter, or one saved `authors` collection)
  with a rolling `from_publication_date` window plus periodic profile checks costs 3 to 4
  credits/day ($0.0003 to $0.0004) for 20 researchers and 13 to 23 credits/day ($0.0013 to
  $0.0023) for 300 researchers, leaving paper PDF quota intact.
- **Tier-1 author records need zero extra API calls** (**read**, **measured**). OpenAlex
  work-level `authorships[]` already exposes `author.id`, `display_name`, `orcid`,
  `observed_orcids`, `raw_orcid`, `institutions` (with ROR and lineage), `author_position`,
  `is_corresponding`, and `contributor_roles`. PubMed `efetch` XML already exposes
  `<Identifier Source="ORCID">` and `EqualContrib` directly under `<Author>`.

## OpenAlex `/authors` and `/works` author schema

### Author object attributes

A full `GET /authors/{id}` call is free and returned 26 top-level keys on all three primary
profiles probed on 2027-01-01 (**measured**).

| Field | Behavior and caveats | Class | Source |
| --- | --- | --- | --- |
| `id` | Canonical URL `https://openalex.org/A5...`. Numeric IDs above 5,000,000,000 date from the July 2023 V3 cutover. | read, measured | [Authors][oa-authors], [Disambiguation][oa-disambig] |
| `ids` | Keys `openalex`, `orcid`, `observed_orcids` (plus `ror` on organization authors only). | read, measured | [Authors][oa-authors] |
| `orcid`, `observed_orcids` | Primary ORCID URL (or `null`, true for ~90% of profiles) and every trusted ORCID seen on the profile's works, primary first. Multiple entries can reflect a researcher with two ORCIDs, publisher mis-attachment, or overmerging. | read, measured | [Authors][oa-authors], [ORCID in OpenAlex][oa-orcid] |
| `display_name`, `full_name`, `display_name_alternatives`, `raw_author_names` | Canonical name, parsed full name, deduplicated variants, and raw strings from source works. Free-text search uses `search=`; `display_name.search` is deprecated. | read, measured | [Authors][oa-authors] |
| `affiliations` | List of `{institution, years}` across all publication years, derived from `authorships`. `institution` carries `id`, `ror`, `display_name`, `country_code`, `type`, and `lineage`. | read, measured | [Authors][oa-authors] |
| `last_known_institutions` | Institutions from the most recent publication year naming one (replaces deprecated singular `last_known_institution`). Lags behind job moves until a paper appears with the new address; polluted if a homonym paper merges in. | read, measured | [Authors][oa-authors] |
| `current_institutions` | Self-reported or member-curated current workplace, launched 2026-12-31. Empty `[]` on nearly every profile, including all three probed researchers (even claimed profile `A5035293995`). | read, measured | [Authors][oa-authors] |
| `is_claimed`, `type` | `is_claimed` is `true` when the author verified ownership (updates daily). `type` is `human`, `organization`, `software-agent`, or `null` (most profiles are `null`). | read, measured | [Authors][oa-authors] |
| `works_count`, `cited_by_count`, `summary_stats`, `counts_by_year` | Derived from linked works. Profiles with `works_count: 0` are hidden from list results by default. `counts_by_year` sort order varies across entity types; sort by `year` in client code. | read | [Authors][oa-authors] |
| `works_api_url`, `awards_api_url` | Ready-made filter URLs (`https://api.openalex.org/works?filter=author.id:A...`). | read, measured | [Authors][oa-authors] |
| `created_date`, `updated_date` | `created_date` is the date OpenAlex added the author's earliest work (not profile creation). `updated_date` is an ISO 8601 UTC timestamp without `Z` that moves on any change, including routine citation-count recomputation (all three probed profiles showed `2026-12-31T07:32:10`). | read, measured | [Authors][oa-authors] |

### Works author-filtering keys

| Filter key | Semantics | Class | Source |
| --- | --- | --- | --- |
| `authorships.author.id` | Matches works by one or up to 100 `\|`-joined author IDs (shorthand `author.id`). Searches all kept authorships (up to 5,000), even when list results truncate `authorships` at 100. | read, measured | [Authorships][oa-authorships], [Filtering][oa-filtering] |
| `authorships.author.orcid` | Matches the resolved author's primary `orcid` or any entry in `observed_orcids`. Newly observed ORCIDs take up to one day to propagate to `/works`. | read | [ORCID in OpenAlex][oa-orcid], [Authorships][oa-authorships] |
| `authorships.raw_orcid` | Matches the exact ORCID deposited by the publisher or repository on that work, before OpenAlex trust filtering. | read | [ORCID in OpenAlex][oa-orcid], [Authorships][oa-authorships] |
| `authorships.author.id:null` / `!null` | Selects works with at least one unassigned authorship (`null`) or works where every authorship has an ID (`!null`). | read | [Authorships][oa-authorships] |
| `authorships.institutions.lineage` | Matches an institution and all its ROR child units (labs, hospitals, departments). Also available on `/authors` as `affiliations.institution.lineage` and `last_known_institutions.lineage`. | read, measured | [Authors][oa-authors], [Authorships][oa-authorships] |
| `authorships.is_corresponding`, `corresponding_author_ids` | Filters by corresponding-author status or ID. | read | [Authorships][oa-authorships], [Filtering][oa-filtering] |

### Pagination and cursors

| Rule | Detail | Class | Source |
| --- | --- | --- | --- |
| `per_page` | Default 25, supported maximum 100 (`200` is still accepted for legacy compatibility; above 200 returns `400`). | read | [Paging][oa-paging] |
| Basic paging | `page * per_page` cannot exceed 10,000 results. | read | [Paging][oa-paging] |
| Cursor paging | Start with `cursor=*`, pass `meta.next_cursor` on each subsequent call until `null`. Keyless requests work on page 1 (`200 OK`) and return `401` (`"API key required for cursor paging"`) on page 2. | read, measured | [Paging][oa-paging] |
| Stable walks | Relevance-sorted searches can drift across pages. Pass a stored-field sort such as `sort=publication_date:desc` and deduplicate returned IDs. | read | [Paging][oa-paging] |

### Merge, redirect, and deletion behavior

OpenAlex has two distinct lifecycle paths when duplicate author profiles collapse:

| Event | API behavior | Permanence and bulk repair | Class | Source |
| --- | --- | --- | --- | --- |
| OpenAlex clean-up merge | `GET /authors/{old_id}` resolves server-side and returns `200 OK` directly (no HTTP 301/302 `Location` header) with `id` set to the surviving profile. Measured on `A5107411446`, which returned `200` with `id: https://openalex.org/A5107863564`. Chains follow to the end (`A -> B -> C` returns `C`). | Best effort, not a permanence promise; store ORCID alongside OpenAlex ID. Bulk mapping lives in `authors/merged_ids.csv.gz` (daily snapshots since 2026-10-27; public quarterly snapshot from 2027-01-13). | read, measured | [Get Singleton][oa-single], [Sync][oa-sync], [Disambiguation][oa-disambig] |
| Merged ID in a list filter | Filters on a merged author ID (on `/authors` or `/works`) return the survivor's records and populate `meta.merged_ids: [{"id": ..., "merge_into_id": ...}]`. Measured on `/authors?filter=ids.openalex:A5107411446\|A5023888391`. | Allows batched polling to rewrite local IDs in place without extra calls. | read, measured | [Get Singleton][oa-single] |
| User self-serve merge (emptied profile) | Moving all works from duplicate profile B to profile A empties B. OpenAlex deletes B the same day (unless B is claimed); `GET /authors/{B}` then returns `404` with **no redirect**. | No `merged_ids` entry exists for deleted profiles; there is no author deletion log. | read | [Authors][oa-authors], [Disambiguation][oa-disambig], [Sync][oa-sync] |
| Unassigned authorship (`author.id: null`) | Occurs for non-person strings, removed entries, and about half of authorships on ~5.5 million works first added between 2025-11-04 and 2025-12-19 (the gap between V3 ending and the `openalex-walden` nightly matcher starting on 2025-12-20). Legacy sentinel IDs `A9999999999` and `A5317838346` no longer resolve. | Older unassigned authorships are not re-matched automatically. When one later receives an ID via cleanup or curation, the work's `updated_date` moves. | read | [Disambiguation][oa-disambig], [Authorships][oa-authorships] |

## Live disambiguation benchmark on three researchers

On 2027-01-01 UTC we probed OpenAlex (`/authors?search=`, `/authors?filter=orcid:`,
`/authors/{id}`, and `/works?filter=authorships.author.id:`) and the ORCID Public API v3.0
(`/v3.0/{orcid}/record`) for three senior biomedical researchers. OpenAlex's own database-wide
benchmark (2026-11-22, LLM-judged on 2,640 sampled profiles) reports 97.1% precision and 91.6%
recall, noting that missing works (splitting) outweigh wrong works (merging) (**read**,
[Disambiguation][oa-disambig]). All three tested researchers exhibited live splitting, and two
exhibited live cross-person mixing (**measured**).

### Side-by-side summary

| Researcher | ORCID | ORCID career / work groups | Primary OpenAlex ID (works) | Total OpenAlex IDs for person | Split works off primary | Homonym mixing observed |
| --- | --- | --- | --- | --- | --- | --- |
| Joseph R. Ecker | `0000-0001-5799-5895` | UPenn 1987 to 2000; Salk 2000 to present; HHMI 2011 to 2026 / **974** groups | `A5035293995` (671, claimed) | **9** (2 with ORCID, 7 without) | **20** (incl. 8 in 2026) | Splinter `A5129987806` carries Ecker's ORCID and 2026 authorship but displays co-author name "Grace XY Zheng" |
| Michael E. Greenberg | `0000-0003-1380-2160` | Harvard Medical School 1986 to present / **0** groups | `A5068099853` (350, unclaimed) | **3** (1 with ORCID, 2 without) + 1 paper on homonym | **3** (+ 1 on homonym) | 2026 HMS Neurobiology paper `W7255219833` landed on Sanofi homonym `A5051311780` (ORCID `0000-0002-4085-4348`); split `A5111668102` mixes 1 HMS and 1 unrelated paper |
| Junying Yuan | `0000-0003-2405-6036` | MGH 1990 to 1996; HMS 1996 to 2020; SIOC 2020 to present / **17** groups | `A5085141843` (331, unclaimed) | **4** (3 with same ORCID, 1 without) | **32** (incl. 17,768 citations on `A5113531950` and 3 in 2026) | Main profile `A5085141843` absorbed 2026 Shanxi Cancer Hospital paper `W7164642826` and Zhengzhou hospital papers (2016 to 2024), polluting `last_known_institutions` |

*All rows **measured** 2027-01-01 UTC.*

### Joseph R. Ecker (Salk Institute for Biological Studies)

- **Even a claimed profile with a complete ORCID splits on recent papers** (**measured**).
  `A5035293995` (`is_claimed: true`, 671 works, 140,560 citations) holds his core record across
  UPenn, Salk, and HHMI, but 20 additional works sit on 8 secondary profiles:
  - `A5129622705` ("Joseph R. Ecker", 11 works, no ORCID): holds five 2026 Salk/HHMI brain-atlas
    papers (`W4417398541`, `W7116966949`, `W7127374744`, `W7128390028`, `W7225862195`) plus older
    Salk/ethylene papers. None arrived with `raw_orcid`.
  - `A5037372005` ("Joe Ecker", 2 works, no ORCID): two 2026 Salk papers (`W7117299795`,
    `W7222102641`), printed as `"Joseph R. Ecker"` and `"Ecker, Joe"`.
  - `A5129987806` (1 work, 2026 `W7138845287`, **carries Ecker's ORCID `0000-0001-5799-5895`**):
    the work's authorship has `raw_author_name: "Joseph R. Ecker"` with Salk/HHMI affiliations
    and Ecker's `raw_orcid`, yet the splinter profile's `display_name` is `"Grace XY Zheng"` (a
    co-author on the same paper whose own authorship sits at `A5108533437`).
  - `A5169587309` ("Joseph Robert Ecker", 1 work, Salk 2016) plus 4 unaffiliated plant-biology
    and ethylene stubs (`A5108771182`, `A5171224171`, `A5023146777`, `A5021159523`, 5 works).
- **Homonyms separated cleanly** (**measured**): `A5108743085` (J. G. Ecker, Rensselaer
  Polytechnic Institute, optimization, 61 works) and `A5060474236` (Joseph A. Ecker, Ionis
  Pharmaceuticals, 5 works) did not merge into `A5035293995`.

### Michael E. Greenberg (Harvard Medical School)

- **Exact-name homonym stole a 2026 paper across ORCIDs** (**measured**). `A5068099853`
  ("Michael Eldon Greenberg", 350 works, 136,757 citations, ORCID `0000-0003-1380-2160`) covers
  his career from Rockefeller (1979 to 1985) and NYU (1984 to 1988) through Harvard (1987 to
  2026) and Boston Children's Hospital (1994 to 2021). However, a second researcher named
  Michael E. Greenberg at Sanofi (`A5051311780`, 45 works, influenza/vaccines, ORCID
  `0000-0002-4085-4348`) absorbed the Harvard neurobiologist's 2026 paper `W7255219833`
  ("Ligand barcoding identifies LRP1 as a receptor for VGF", affiliated to `Department of
  Neurobiology, Harvard Medical School`, with `raw_orcid: null`). Because `W7255219833` arrived
  without an ORCID, OpenAlex routed it to the wrong Michael E. Greenberg and added
  `Harvard University` to the Sanofi researcher's `last_known_institutions`.
- **Small splits** (**measured**): `A5111668102` ("M. E. Greenberg", 2 works, no ORCID) holds
  his 2011 HMS Neurobiology review `W2119137351` mixed with an unrelated 2009 vascular-protein
  paper (`W2184585827`). `A5009516063` ("E Greenberg Michael", 1 work) holds a 2016 autism
  paper (`W2750292332`).
- **ORCID works list was empty** (**measured**): `pub.orcid.org/v3.0/0000-0003-1380-2160/record`
  confirmed HMS employment (Chair and Professor, 1986 to present) but listed 0 works.

### Junying Yuan (Harvard Medical School to IRCBC, SIOC, CAS)

- **Three profiles share the exact same ORCID, and singleton lookup hides two of them**
  (**measured**). Filtering `/authors?filter=orcid:0000-0003-2405-6036` returned 3 profiles:
  1. `A5085141843` (331 works, 97,231 citations): spans both Harvard (1990 to 2023) and
     SIOC/CAS (2005 to 2026). The institutional move did not sever her main timeline, because
     collaborative SIOC papers overlapped her late Harvard years.
  2. `A5113531950` (**28 works, 17,768 citations**): spans both Harvard Medical School (12
     years, including high-impact cell-death and autophagy papers) and a 2026 IRCBC/SIOC paper
     (`W7127096474`, carrying her `raw_orcid`).
  3. `A5122382133` (**2 works, 46 citations**): two 2026 IRCBC/SIOC papers (`W7119530283`,
     `W7134911483`), both carrying her exact `raw_orcid` and full IRCBC/SIOC affiliation.
  - A fourth ORCID-less stub `A5106222884` (2 works) holds her 1996 mouse `Ice/ced-3` paper
    (`W313562063`).
  - Calling the singleton endpoint `GET /authors/orcid:0000-0003-2405-6036` returned **only**
    `A5085141843` (**measured**), silently missing 30 ORCID-linked works and 17,814 citations.
- **Homonym overmerging polluted her main profile** (**measured**). Name search returned 22
  profiles spanning at least five distinct people named Junying Yuan (Nanfang College Guangzhou
  in computer science, Third Affiliated Hospital of Zhengzhou University in pediatrics, Shanxi
  Medical University / Shanxi Provincial Cancer Hospital in oncology, Beijing Normal University
  in hydrology, plus three mega-overmerged Chinese profiles). One 2026 Shanxi Cancer Hospital
  paper (`W7164642826`, `"STK33 is required for the differentiation of spermatocytes..."`,
  `raw_orcid: null`) and three years of Zhengzhou hospital papers (2016 to 2024) merged into
  `A5085141843`, adding three wrong institutions to her `last_known_institutions`.
- **Affiliation normalization nuance for IRCBC** (**measured**). On her 2026 papers, OpenAlex
  mapped `"Interdisciplinary Research Center on Biology and Chemistry, Shanghai Institute of
  Organic Chemistry, Chinese Academy of Sciences"` to `Shanghai Institute of Organic Chemistry`
  and `Chinese Academy of Sciences`; the standalone institution entity
  `Interdisciplinary Research Center of Biology and Chemistry` appeared in only two years
  (2015, 2018) on `A5085141843`. Queries filtering by IRCBC alone miss most of her post-2020
  output (**inferred**).

### Role of ORCID Public API v3.0 in curation

| Fact | Class | Source |
| --- | --- | --- |
| Public read endpoints (`GET https://pub.orcid.org/v3.0/{orcid}/record`, `/person`, `/employments`, `/works` with `Accept: application/json`) require no authentication for public fields. | read, measured | [ORCID Read Tutorial][orcid-read] |
| Anonymous API limits: 12 req/s (40 req/s burst, `503` if exceeded) and 25,000 reads/day per IP address. A free registered Public API Client ID raises the quota to 100,000 reads/day. | read | [ORCID API Limits][orcid-limits] |
| `person.other-names` and `activities-summary.employments` give authoritative name variants (such as `"Joe"` for Ecker and `"Yuan J Y"`, `"Yuan Junying"` for Yuan) and dated institution moves (MGH 1990 to 1996, HMS 1996 to 2020, SIOC 2020 to present), which cleanly separate homonyms. | measured | ORCID probes 2027-01-01 |
| ORCID works lists are high precision when populated, but coverage is erratic (974 vs 0 vs 17 work groups across three major PIs), so an empty or small ORCID works list never implies missing papers. | read, measured | [ORCID in OpenAlex][oa-orcid], ORCID probes |

## Incremental polling patterns and daily credit cost

### Key constraints and updates since November 2026

Two OpenAlex policy and API details directly govern polling design:

| Constraint | Detail | Class | Source |
| --- | --- | --- | --- |
| Sync date filters are paid only | `from_created_date`, `from_updated_date`, `to_created_date`, `to_updated_date`, and sorting works by `created_date` or `updated_date` require a Member+ ($10,000/yr) or Partner ($20,000+/yr) plan. Free and keyless requests receive `403 Plan upgrade required` (verified live on both `from_updated_date` and `from_created_date`). | read, measured | [Sync][oa-sync], [Filtering][oa-filtering] |
| Free-tier budget and reset mechanics | One free key gives $1/day (10,000 credits at $0.0001/credit). Single-entity gets are free; list+filter calls cost 1 credit ($0.0001); search calls cost 10 credits ($0.001); content PDF downloads cost 100 credits ($0.01). Since 2026-12-16 each account has its own fixed daily reset time (`X-RateLimit-Reset` / `/rate-limit`'s `resets_at`) rather than midnight UTC. | read, measured | [Example costs][oa-costs], [Authentication][oa-auth] |
| Multi-account pooling rule | OpenAlex states that free keys driven by one app count as one client and share one $1/day free budget, returning `429` when rotated. | read | [Authentication][oa-auth] |
| Batch OR cap and Collections | Any single `\|` filter accepts up to 100 values. For more than 100 authors, a saved `authors` collection (`POST /collections`, free to create and edit with a personal API key; org keys are not accepted) supports live filtering on `/works?filter=authorships.author.id:col_...` up to 100,000 authors in one clause. | read | [Filtering][oa-filtering], [Collections][oa-collections] |
| Pulled works | Since 2026-11-19 default `/works` queries exclude retracted, withdrawn, and removed works. Add `include_pulled=true` when polling if retraction detection is needed. | read | [Sync][oa-sync], [Filtering][oa-filtering] |

### Recommended free-tier polling loop for Tier-2 curated authors

Because `from_updated_date` and `from_created_date` are unavailable on a free key, incremental
polling combines three low-cost, free-tier queries (**inferred** from read and measured API
mechanics):

1. **Daily new-works poll (`from_publication_date` rolling window).** Each curated Tier-2
   researcher maps to a vetted list of 1 to 4 OpenAlex author IDs (capturing known ORCID-less
   splits such as Ecker's `A5129622705` and `A5037372005`, which `authorships.author.orcid`
   would miss). Query `/works` with `filter=authorships.author.id:<up to 100 IDs>,from_publication_date:<today - 60d>`
   (or a saved `authors` collection ID), `sort=publication_date:desc`, `per_page=100`, and
   `select=...` (1 credit per page; measured 1 credit on a 3-author 2026 batch returning 45
   works). The 60-to-90-day overlap absorbs publisher indexing delays and preprint-to-journal
   updates; upsert locally by work `id`.
2. **Weekly author-profile health and merge sweep.** Batch-fetch all tracked author IDs via
   `GET /authors?filter=ids.openalex:<100 IDs>&select=id,orcid,observed_orcids,works_count,updated_date&per_page=100`
   (1 credit per 100 IDs). Read `meta.merged_ids` to rewrite merged IDs, flag any requested ID
   missing from both `results` and `meta.merged_ids` as deleted (`404`), and run a targeted
   full-career backfill for any author whose `works_count` increased beyond what the rolling
   window captured (catching backdated digitizations or newly reassigned historical papers).
3. **Weekly ORCID splinter detector.** Batch-query tracked ORCIDs via
   `GET /authors?filter=orcid:<100 ORCIDs>&select=id,display_name,orcid,works_count,last_known_institutions&per_page=100`
   (1 credit per 100 ORCIDs). Any returned OpenAlex ID not already in the researcher's curated
   ID list flags a newly spawned ORCID-linked splinter (such as Yuan's `A5122382133` or Ecker's
   `A5129987806`) for curation review.

### Daily and one-time credit budget (20 to 300 Tier-2 researchers)

Assumptions (**inferred**): each curated Tier-2 researcher spans ~1.5 OpenAlex author IDs on
average (30 IDs for 20 researchers; 450 IDs for 300 researchers), publishes ~15 works/year
(~3.75 works per 90-day rolling window), and holds ~200 career works at onboarding.

| Workload | 20 Tier-2 researchers (~30 IDs) | 300 Tier-2 researchers (~450 IDs) | PDF equivalent ($0.01 = 100 cr) | Class |
| --- | --- | --- | --- | --- |
| Daily 90-day new-works poll (`per_page=100`, `\|`-batched by 100) | 1 to 2 credits ($0.0001 to $0.0002) | 5 to 15 credits ($0.0005 to $0.0015) | 0.01 to 0.15 PDFs/day | inferred |
| Daily profile health + ORCID splinter check (if run daily rather than weekly) | 2 credits ($0.0002) | 8 credits ($0.0008) | 0.02 to 0.08 PDFs/day | inferred |
| **Total steady-state daily polling** | **3 to 4 credits ($0.0003 to $0.0004)** | **13 to 23 credits ($0.0013 to $0.0023)** | **< 0.25 PDFs/day (< 0.25% of $1 key)** | inferred |
| One-time initial career backfill (`~200` works/PI, `per_page=100`) | ~40 credits ($0.004) | ~600 credits ($0.06) | 0.4 to 6 PDFs once | inferred |
| One-time curation name discovery (2 to 3 `search=` calls/PI at 10 credits each) | 400 to 600 credits ($0.04 to $0.06) | 6,000 to 9,000 credits ($0.60 to $0.90) | 4 to 90 PDFs once | inferred |

Using a saved `authors` collection eliminates the 5-chunk minimum on the 300-researcher works
poll (roughly 12 pages at `per_page=100` for ~1,125 works in a 90-day window = 12 credits, or
~2 to 3 credits/day with a 14-day daily window and a 90-day weekly sweep). Either way, steady-state
author tracking uses well under 1% of one free $1/day key and does not compete with PDF content
downloads (**inferred**).

## Zero-extra-call Tier-1 author records from work metadata

`liulab-data` already fetches OpenAlex `authorships` in `_SELECT`
([`labdata/papers/openalex.py`](https://github.com/liuhlab/liulab-data/blob/main/src/labdata/papers/openalex.py))
and PubMed `efetch` XML in [`labdata/papers/pubmed.py`](https://github.com/liuhlab/liulab-data/blob/main/src/labdata/papers/pubmed.py),
but both currently retain only `{name, affiliations}` (**read**). Keeping the rest of the
already-downloaded author payload builds Tier-1 author records with **zero extra API calls**
(**inferred**).

### Present vs missing fields on work-level metadata

| Data field | OpenAlex work `authorships[]` (dehydrated) | PubMed `efetch` `<Author>` XML | Full OpenAlex `/authors/{id}` | Class |
| --- | --- | --- | --- | --- |
| OpenAlex author ID | Present (`author.id`, **nullable**) | Absent | Present (`id`) | read, measured |
| Canonical / parsed name | Present (`author.display_name`, `raw_author_name`) | Present (`LastName`, `ForeName`, `Initials`, `CollectiveName`) | Present (+ `display_name_alternatives`, `raw_author_names`) | read, measured |
| ORCID | Present: `raw_orcid`, resolved `author.orcid`, and `author.observed_orcids` | Present on many recent works as direct child `<Identifier Source="ORCID">` under `<Author>` | Present (`orcid`, `observed_orcids`) | read, measured |
| Author type | Present per byline (`author.type`: `human`, `organization`, `software-agent`, `null`) | Absent | Present (`type`, set only when all works agree) | read, measured |
| Per-work affiliations & ROR | Present (`raw_affiliation_strings`, `institutions` with `id`/`ror`/`country_code`/`type`/`lineage`, `countries`, `affiliations` mapping) | Present (`AffiliationInfo/Affiliation`; optional `AffiliationInfo/Identifier`) | Aggregated full-career `affiliations` (`{institution, years}`), `last_known_institutions`, `current_institutions` | read, measured |
| Byline role metadata | Present (`author_position`, `is_corresponding`, `contributor_roles`, `acted_on_behalf_of`) | Present (`EqualContrib="Y"` attribute on `<Author>`, byline order) | Absent (work-level only) | read, measured |
| Career metrics and topics | Absent (only computable over locally ingested works) | Absent | Present (`works_count`, `cited_by_count`, `summary_stats`, `counts_by_year`, `topics`, `topic_share`, `is_claimed`, `awards_count`, `updated_date`) | read, measured |

### Live comparison on one 2026 paper (PMID 43199580 / `W4409036559`)

On a 17-author 2026 Harvard Medical School paper from the Greenberg lab (**measured**):

- PubMed `efetch` XML carried `<Identifier Source="ORCID">` directly under `<Author>` (not
  under `<AffiliationInfo>`) for **13 of 17 authors**, alongside `EqualContrib="Y"` on co-first
  authors and multiple `<AffiliationInfo><Affiliation>` entries.
- OpenAlex work-level `authorships[]` carried `raw_orcid` for the same **13 of 17 authors**,
  resolved `author.orcid` for **16 of 17 authors** (propagating 3 extra ORCIDs from resolved
  author profiles at zero extra cost), `author.id` for all 17, ROR-backed `institutions` with
  `lineage`, `is_corresponding: true`, and CRediT `contributor_roles`.

### Tier-1 extraction pitfalls to handle

1. **List responses truncate `authorships` at 100 authors** (**read**, **measured**). On two
   multi-hundred-author autophagy guidelines papers (`W2752326209`, `W3108936441`), the `/works`
   list response returned only the first 100 authorships and omitted Junying Yuan even though
   the `authorships.author.id` filter matched her. Check `is_authors_truncated` on every work;
   when `true` and complete co-author extraction matters, issue one **free** singleton
   `GET /works/{id}?select=authorships` (returns up to 5,000 authorships).
2. **`author.id` can be `null`** (**read**). Roughly half of authorships on works first added
   between 2025-11-04 and 2025-12-19, plus removed or non-person entries, carry `author.id: null`.
   Tier-1 ingestion should key resolved authors by `author.id` (falling back to normalized ORCID
   when `author.id` is `null` and `raw_orcid` is not duplicated across co-authors on that work)
   and keep unlinked byline rows separate rather than merging by raw name string (**inferred**).
3. **Hydrate lazily** (**inferred**). Only call `/authors` (free single-entity `GET /authors/{id}`
   or 1-credit batches of 100 via `filter=ids.openalex:...`) when a Tier-1 author is promoted to
   Tier-2 or when a query explicitly needs career-wide metrics (`works_count`, `h_index`,
   `topics`, `last_known_institutions`).

## Probes executed

All probes ran on 2027-01-01 UTC with no API key (read-only public endpoints; total OpenAlex
spend $0.0049 out of the $0.10 keyless budget):

```bash
# OpenAlex author name discovery and homonym checks
curl -s "https://api.openalex.org/authors?search=Joseph%20Ecker&per_page=25"
curl -s "https://api.openalex.org/authors?search=Michael%20E%20Greenberg&per_page=25"
curl -s "https://api.openalex.org/authors?search=Michael%20Greenberg&filter=affiliations.institution.lineage:I136199984&per_page=25"
curl -s "https://api.openalex.org/authors?search=Junying%20Yuan&per_page=25"

# OpenAlex ORCID filter vs singleton lookup, and full author schemas
curl -s "https://api.openalex.org/authors?filter=orcid:0000-0001-5799-5895&per_page=25"
curl -s "https://api.openalex.org/authors?filter=orcid:0000-0003-1380-2160&per_page=25"
curl -s "https://api.openalex.org/authors?filter=orcid:0000-0003-2405-6036&per_page=25"
curl -s "https://api.openalex.org/authors/orcid:0000-0003-2405-6036?select=id,display_name,works_count"
curl -s "https://api.openalex.org/authors/A5035293995"
curl -s "https://api.openalex.org/authors/A5068099853"
curl -s "https://api.openalex.org/authors/A5085141843"

# Split/homonym work inspection and pipe-batched incremental poll
curl -s "https://api.openalex.org/works?filter=authorships.author.id:A5035293995|A5068099853|A5085141843,from_publication_date:2026-01-01&sort=publication_date:desc&per_page=5"

# Merged IDs, sync filter 403, and keyless cursor paging 401
curl -sD - "https://api.openalex.org/authors/A5107411446?select=id,display_name,works_count"
curl -s "https://api.openalex.org/authors?filter=ids.openalex:A5107411446|A5023888391&select=id,display_name"
curl -s "https://api.openalex.org/works?filter=from_updated_date:2026-12-01&per_page=1"
curl -s "https://api.openalex.org/works?filter=from_created_date:2026-12-01&per_page=1"
curl -s "https://api.openalex.org/works?filter=authorships.author.id:A5035293995&per_page=2&cursor=*&select=id"

# ORCID Public API v3.0 and PubMed XML
curl -s -H "Accept: application/json" "https://pub.orcid.org/v3.0/0000-0001-5799-5895/record"
curl -s -H "Accept: application/json" "https://pub.orcid.org/v3.0/0000-0003-1380-2160/record"
curl -s -H "Accept: application/json" "https://pub.orcid.org/v3.0/0000-0003-2405-6036/record"
curl -s "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi?db=pubmed&id=43199580&retmode=xml"
```

## Left uncertain

- **Live Collections write/filter behavior.** Not probed because `POST /collections` requires
  a personal API key. Behavior above is **read** from [Collections][oa-collections].
- **Exact merge-history longevity.** OpenAlex describes both API merged-ID resolution and
  `authors/merged_ids.csv.gz` as best effort without a guaranteed retention window.
- **Future standalone `/authorships` endpoint.** OpenAlex docs note that a standalone
  `/authorships` list endpoint is planned, with no release date stated ([Authorships][oa-authorships]).

[oa-auth]: https://help.openalex.org/api/authentication/
[oa-authors]: https://help.openalex.org/data/authors/
[oa-authorships]: https://help.openalex.org/data/authorships/
[oa-collections]: https://help.openalex.org/api/collections/
[oa-costs]: https://help.openalex.org/access/example-costs/
[oa-disambig]: https://help.openalex.org/data/authors/disambiguation/
[oa-filtering]: https://help.openalex.org/api/filtering/
[oa-orcid]: https://help.openalex.org/data/authors/orcid/
[oa-paging]: https://help.openalex.org/api/paging/
[oa-single]: https://help.openalex.org/api/get-single-entities/
[oa-sync]: https://help.openalex.org/access/sync/
[orcid-limits]: https://info.orcid.org/ufaqs/what-are-the-api-limits/
[orcid-read]: https://info.orcid.org/documentation/api-tutorials/api-tutorial-read-data-on-a-record/
