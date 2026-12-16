# Work list — review of `hotfix/validation-explicit-failures`

Reviewed against `dev` (merge base `cea0dd0`). New unit tests pass (`17 passed`).

## What this change does
Adds `--fix-manifest` to `fsdb_healthcheck`, splits scan validation into a reason-list
helper (`_scan_dataset_issues`), adds `_rebuild_scan_files_json` to rebuild a scan's
`files.json` from its on-disk fileset dirs, and classifies failing scans as "recoverable"
vs "bad" (deletable).

**Load assumed:** a human operator runs this CLI by hand on one local FSDB at a time (not
high concurrency), possibly large DBs. Safety and traversal cost are the concerns.

---

## Must fix

### 1. ~~Corrupt-manifest scans with intact data get deleted (recoverability gate too strict)~~ — RESOLVED
`src/commons/plantdb/commons/cli/fsdb_healthcheck.py:94-104` and `:255-280`

- Resolution: `metadata` dir is guaranteed at Scan creation (via `create_scan` →
  `_store_scan_metadata`), so requiring it is correct. Added the missing piece:
  `is_recoverable_scan` now also requires a **non-empty** fileset dir (a dir with at
  least one file) — "nothing to save" from an empty one. `configs` is only special at the
  FSDB root, so it is no longer excluded at scan level (kept user's edits; `extra_dirs=[]`
  in `_rebuild_scan_files_json`).

- Missing `metadata` dir, or no fileset dirs yet → `is_recoverable_scan` returns False → scan goes to `bad_dir` → `--fix` trashes it *with the data intact*.
- `_rebuild_scan_files_json` can actually salvage these (it works from fileset dirs and handles the zero-fileset case fine).
- Fix: make `is_recoverable_scan` match what `_rebuild_scan_files_json` tolerates, OR explicitly keep missing-metadata as a delete case with a comment + test locking that in.
- Risk if skipped: silent data loss in the exact case the feature claims to recover.

## Should fix

### 2. ~~`validate_json_fileset=True` never returns fileset failures as issues~~ — RESOLVED
`src/commons/plantdb/commons/fsdb/validation.py:240-245`

- `_is_valid_fileset` result was discarded; a fileset listed in `files.json` but missing on
  disk was only logged, and `_is_scan_dataset(validate_json_fileset=True)` returned True.
- Fix: `_scan_dataset_issues` now appends a `Broken fileset '<id>' in '<scan>'.` reason when
  `_is_valid_fileset` returns False, so the scan is flagged invalid and the reason surfaces.
  No production path uses `validate_json_fileset=True`, so this only affects the flag's
  (previously dead) contract. + tests for missing-fileset-on-disk.

### 3. delete-vs-keep logic is untested (riskiest new code)
`fsdb_healthcheck.py:94-104, 225-236`

- `is_recoverable_scan`, `report_scan_problems`, and the `bad_dir`/`recoverable_dir` routing
  have no tests.
- Fix: test `is_recoverable_scan` (clean filesets / metadata-only / missing-metadata) and one end-to-end check that `--fix-manifest` rebuilds without deleting.

## Nice to have

### 4. ~~`--fix` walks the whole DB twice~~ — RESOLVED
`fsdb_healthcheck.py:113-121`, `:126-143`

- Resolution: extracted `_scan_paths(scan_dirs)` into a single shared expansion of
  timelapse-container children + standalone scans, used by both fix passes. `main` now runs
  one pass: `if fix_missing` runs `fix_missing_scans_reference(..., rebuild_manifests=fix_manifest)`
  (rebuilding recoverable manifests inline), `elif fix_manifest` runs `fix_bad_scan_manifests`.
  So `--fix` (both flags) walks the DB once instead of twice; `--fix-missing` alone still only
  reports; `--fix-manifest` alone still rebuilds.

- `fix_missing_scans_reference` then `fix_bad_scan_manifests` each re-walk every scan and
  rerun `_is_scan_dataset` + `is_recoverable_scan`.
- Fix: reuse the traversal/recoverable list from the first pass.

### 5. ~~Fileset-directory knowledge duplicated in two places~~ — RESOLVED
`fsdb_healthcheck.py:262-289` vs `file_ops.py:_rebuild_scan_files_json`

- `is_recoverable_scan` and `_rebuild_scan_files_json` each independently encoded which dirs
  are filesets (`metadata`/`configs`/hidden). Agree today, can drift.
- Fix: share one predicate — new `_is_scan_fileset_dir` in `file_ops.py` is now the single
  source of truth, used by both the manifest rebuild and `is_recoverable_scan`.

---

## Lean
~15 lines of duplicate traversal check can be removed (finding 4 + folding
`report_scan_problems`/`is_recoverable_scan` into one shared check).

## Not checked
- ~~No end-to-end CLI run against a real scan tree~~ — now covered by
  `src/commons/tests/test_fsdb_healthcheck.py` (11 tests): intentional manifest corruption
  (missing/empty/invalid/nofilesets) rebuilt to disk ground truth, `--fix-missing` pruning,
  non-recoverable scan routing to trash, and `main`/flag wiring via `Click CliRunner`.
- No CI/test-runner config examined.
