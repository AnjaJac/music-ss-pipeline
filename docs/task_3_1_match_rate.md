# Task 3.1 — `int_track_matched` Match Rate

**Model:** `models/intermediate/int_track_matched.sql`
**Computed on:** 2026-08-04
**How to reproduce:**
```sql
SELECT match_confidence, is_matched, COUNT(*)
FROM ANALYTICS.INTERMEDIATE.int_track_matched
GROUP BY match_confidence, is_matched;
```

## Results

| match_confidence | is_matched | count | % of total |
|---|---|---|---|
| `exact` | true | 332 | 9.5% |
| `track_name_only` | true | 601 | 17.2% |
| `NULL` (no candidate) | false | 2,570 | 73.4% |
| **Total (all Chinook tracks)** | | **3,503** | 100% |

**Overall match rate (any confidence tier): 933 / 3,503 ≈ 26.6%**

## Sanity check (per Task 3.1 failure criteria)

Match rate is neither 0% nor 100%, which would each indicate a normalization or join bug. 26.6% is considered a plausible, defensible result given known, structural factors that suppress the match rate independent of matching-logic correctness:

- **Non-music content in Chinook.** Chinook's `tracks` table includes TV/video episode titles (e.g. *The Office*, *Battlestar Galactica*, *Lost* — confirmed during Task 2.3 exploration), which cannot and should not match anything in Spotify's music-only dataset.
- **Non-Latin-script exclusion.** `normalize_track_name()` intentionally nulls out titles that normalize to an empty string (e.g. CJK-script titles), preventing false-positive collisions (Task 2.3). These tracks are structurally unmatchable in v1 and are documented as a known limitation there.
- **Catalog era/genre mismatch.** Chinook is a small (3,503-track), older, classic-rock/classical-heavy demo dataset; Spotify's 114k-row sample skews toward broader and more contemporary genres. Meaningful non-overlap between the two catalogs is expected.

## Match-confidence tiering (validation)

`match_confidence` distinguishes two levels of confidence rather than a single exact-match flag, per the TDD's `match_confidence` column design (included specifically "to avoid a future breaking schema change," Section 5.2):

- **`exact`** — both `track_name_normalized` and `artist_name_normalized` match.
- **`track_name_only`** — track name matches, but artist does not (or is NULL on either side).

A manual spot-check of 20 `track_name_only` cases (see PR notes / conversation log) confirmed these are overwhelmingly **genuine title collisions between different, unrelated songs** (e.g. "Crying In The Rain" — Lenny Kravitz vs. The Everly Brothers; "Proud Mary" — CCR vs. Andreas Gabalier), not normalization bugs. This validates the tiered design: a single-tier, track-name-only exact match would have falsely treated all 601 of these as confident matches. One minor edge case was identified (`"Voodoo"` vs. `"Voodoo?"` — the `?` was stripped by special-character normalization, causing two genuinely different songs to collide on `track_name_normalized`) — correctly caught and demoted by the artist-name check, not requiring a fix at this time.

## Known limitations (v1)

- **Exact-match only** (on normalized strings) — no fuzzy/edit-distance matching. Deferred to Phase 2 per TDD Section 5.2/10.
- **Non-Latin-script titles are unmatchable** — normalize to NULL by design (Task 2.3), preventing false collisions but also preventing any real matches for these tracks.
- **Generic/common song titles can produce false "track_name_only" candidates** — mitigated, not eliminated, by the artist-name tiebreak.
- Multiple candidate matches for a single Chinook track are resolved deterministically (prefer `exact` over `track_name_only`; tie-break on lowest `spotify_track_id`) — see model SQL comments for details.

## Regression Threshold (Task 3.5)

**Enforced by:** `tests/int_track_matched_match_rate_floor.sql`
**Threshold:** match rate must not fall below **20%**

### Rationale

The task backlog originally framed this as "flagged if match rate drops more than 10% between runs" — but since Chinook and Spotify are static, one-time-loaded datasets (per TDD Section 1.3, no real-time/streaming ingestion), there is no natural "next run" where the underlying source data would independently change. A relative "drop between runs" comparison isn't meaningfully trackable without additional state dbt doesn't natively provide.

Instead, this is implemented as a **fixed absolute floor**: the test fails if the match rate ever drops below 20%. This is a regression guard against changes to the *matching logic itself* — `normalize_track_name()`, the join condition, or the confidence-tiering logic in `int_track_matched` — rather than a monitor for data drift.

The 20% floor was chosen as a buffer below the current confirmed baseline of **26.6%** (see above), giving room for minor, legitimate variation while still catching a meaningful regression (e.g. a normalization macro accidentally over- or under-matching).

### Verification

The test was confirmed to correctly fail when the threshold was temporarily raised above the real match rate (tested at 0.30, which correctly triggered `FAIL`), then restored to 0.20 and confirmed passing again — proving the test genuinely detects a below-threshold condition rather than always passing regardless of input.