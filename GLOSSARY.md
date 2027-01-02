# Glossary

Domain vocabulary for `liulab-paper`. Each entry states what the term means in the paper,
supplement, and author domain without tying it to code details.

## Glossary

### Paper key

The canonical identifier for one publication in the store. A paper key takes one of three
forms: a bare PubMed ID string of digits when a PMID is known, a lower-case normalized DOI
when no PMID is known, or a local key for an unpublished or unindexed manuscript. As a paper
gains a DOI or PMID, it rekeys forward without losing stored files or curation history.

### Local key

A synthetic paper key of the form `local:<ulid>` assigned to a manually added or unpublished
manuscript before it has a DOI or PMID. It is globally unique, time-sortable, and designed to
rekey cleanly to a DOI or PMID once the paper is published or indexed.

### Placeholder PMID

A small numeric PubMed ID below 100,000 that appears only in BioProject XML links and does
not refer to a real article. Placeholder PMIDs are filtered out so they do not pollute the
download queue or study reads.

### Release

An immutable, self-consistent snapshot of all canonical store tables and derived catalog
indexes under a unique release identifier. Readers pin one release so concurrent updates
never tear reads; a single pointer switch advances readers to a newer release.

### Catalog

A read-only, full-text-searchable summary snapshot distributed with each release so
metadata-only consumers (such as the LIMS web server) can search papers, authors, figures,
and supplements without mirroring the full archive of article files.

### Inbox batch

An append-only delta package written by a producer site (such as LIMS, an HPC job, or a
manual upload) containing new metadata edits, curation changes, or uploaded payload files.
A batch becomes eligible for merge only after its completion marker is written last.

### Compactor

The single canonical writer that reads completed inbox batches, resolves updates by role
precedence, produces the next immutable release snapshot, and advances the active release
pointer atomically.

### Bulk store

A high-volume paper store populated from automated GEO and SRA study links for large-scale
computational analysis. It keeps the default 365-day publication embargo so recent papers wait
for free PubMed Central open-access release before spending paid quota, and it applies standard
supplement size caps.

### Curated store

A lab-maintained paper store holding papers added manually, promoted from bulk records, or
discovered through followed Tier-2 authors. It runs with a zero-day publication embargo so
recent papers try automated routes immediately and settle unavailable works to manual upload
without a one-year wait.

### Priority paper

A paper that receives deep figure and supplement curation, higher non-video supplement size
limits, and front-of-queue metadata processing. A paper is priority when it has at least one
active non-GEO source: a followed Tier-2 author, a manual lab addition, or an explicit
promotion from a bulk GEO link. Papers in a Curated store are priority by default, while a Bulk
store promotes individual papers on demand. Demoting a paper stops future priority work without
deleting files already held.

### Starred paper

A paper marked as a lab-wide highlight for shared reading lists and quick lookup across lab
tools. Starring is a shared curation state separate from priority status: starring does not
change download rules, and unstarring leaves stored files and provenance untouched. Automated
syncs cannot clear a human star mark.

### Tier-1 author

A lazily populated author record derived at zero extra API cost from ingested paper bylines
(OpenAlex authorships and PubMed author lists). Tier-1 captures structured ORCID and
institution links for every paper in the store without mirroring a global author directory.

### Tier-2 author

A lab-followed researcher maintained in human-curated tables separate from automated syncs.
Each Tier-2 record carries canonical name variants, ORCIDs, a dated career affiliation
timeline, included and excluded author IDs, and paper-level include or exclude overrides.

### Homonym guard

The automated check that prevents papers by different researchers who share a name from
entering a Tier-2 author's bibliography. It trusts only paper-level raw ORCID assertions and
matches against the author's dated career institution lineage, routing ambiguous or
unmatched works to human review while periodically checking excluded IDs for stolen papers.

### Logical item

An expected figure, extended data figure, supplementary figure, supplementary table, dataset,
movie, or file declared by a paper's XML or captions. Logical items exist independently of
physical files so bundled supplementary archives can satisfy multiple logical items without
false missing-file alerts.

### Physical file

An actual stored or cataloged file belonging to a paper (article XML, PDF, figure, or
supplement), tracked with its relative path, uncompressed byte size, uncompressed MD5
checksum, source provenance, and asset state. Many-to-many links map physical files to the
logical items they satisfy.

### Asset state

One of six mutually exclusive states describing a paper's figure or supplement item:

- `held`: downloaded and verified against file-type, container, and figure quality rules.
- `degraded`: readable, but below canonical resolution or quality thresholds.
- `cataloged_deferred`: intentionally not downloaded due to policy (such as video files or
  supplements above the size cap), while remaining indexed.
- `declared_unavailable`: declared in the paper's XML or captions, but absent from all
  automated retrieval routes.
- `lost`: retrieval failed (not found, blocked HTML error page, corrupt container, or
  thumbnail too small to use).
- `superseded`: an archived earlier physical file replaced by a higher-quality copy or a
  verified human upload.

### Link feed

The narrow read-only interface through which an external study or record repository supplies
paper keys and accession-to-paper links into the paper store, keeping `liulab-paper` free of
circular dependencies on `liulab-data`.

### Delete guard

The safety limit preventing bulk accidental deletion during cloud synchronization. A routine
sync refuses to remove more than 5% of recorded paper files (minimum one file) unless an
operator explicitly approves the larger count.

### Daily journal

An append-only crash-recovery log recording newly downloaded files and fetch attempts during
a long-running pass before the release tables commit. On startup after an interruption, the
store replays valid journal entries and folds them into the next atomic save.

### Acquisition ladder

The ordered sequence of retrieval routes used to obtain a paper's full text, preferring free
open archives before paid quotas or manual fallback. Automated tiers run from PubMed Central
open-access S3, to OpenAlex, to direct host links, to manual retrieval. A Bulk store holds paid
and manual tiers during a 365-day publication embargo so free routes try first. A Curated store
sets the embargo to zero days so recent papers traverse all tiers on the first pass.

### Split-plane sync

The three-phase synchronization workflow for high-performance computing clusters whose
compute nodes have no internet access. A login node pulls immutable release tables and only
the missing paper files into shared staging, an offline compute node verifies checksums and
activates the release locally, and a login node uploads compute-produced inbox batches back
to cloud storage.
