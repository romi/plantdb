import json
from pathlib import Path

import pytest

from plantdb.commons.fsdb.path_helpers import TIMELAPSE_MARKER_FILE_NAME
from plantdb.commons.fsdb.path_helpers import _scan_path
from plantdb.commons.fsdb.path_helpers import _timelapse_marker
from plantdb.commons.fsdb.path_helpers import _timelapse_path
from plantdb.commons.fsdb.validation import _fileset_files_exists
from plantdb.commons.fsdb.validation import _is_fsdb
from plantdb.commons.fsdb.validation import _is_safe_to_delete
from plantdb.commons.fsdb.validation import _is_scan_dataset
from plantdb.commons.fsdb.validation import _is_valid_fileset
from plantdb.commons.fsdb.validation import _is_valid_id
from plantdb.commons.fsdb.validation import _scan_dataset_issues
from plantdb.commons.fsdb.file_ops import _rebuild_scan_files_json
from plantdb.commons.test_database import dummy_db
from plantdb.commons.test_database import setup_empty_database


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def empty_db_path(tmp_path):
    """Create an empty FSDB (only marker file)."""
    return setup_empty_database(db_path=tmp_path)


@pytest.fixture
def db_with_scan():
    """Create a dummy DB with a single scan (myscan_001)."""
    db = dummy_db(with_scan=True)
    yield db
    db.disconnect()


@pytest.fixture
def db_with_fileset():
    """Create a dummy DB with a scan and a fileset (fileset_001)."""
    db = dummy_db(with_fileset=True)
    yield db
    db.disconnect()


@pytest.fixture
def db_with_file():
    """Create a dummy DB with a scan, fileset and three files."""
    db = dummy_db(with_file=True)
    yield db
    db.disconnect()


# ---------------------------------------------------------------------------
# _is_valid_id tests
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "input_id, expected",
    [
        (123, False),  # non‑string
        (None, False),
        ("", False),  # empty
        ("a" * 129, False),  # too long (>128)
        ("valid_name-01", True),
        ("valid_name-01.test", False),  # dots not allowed
        ("-invalid_start", False),  # leading separator
        ("_invalid_start", False),  # leading separator
        ("invalid/name", False),
        ("bad space", False),
        ("unicodeñ", False),  # non‑ASCII rejected
    ],
)
def test_is_valid_id_various(input_id, expected, caplog):
    """Validate identifier strings and ensure logging on failure."""
    result = _is_valid_id(input_id)
    assert result is expected
    if not expected:
        # At least one error log should have been emitted
        assert any(record.levelname == "ERROR" for record in caplog.records)


# ---------------------------------------------------------------------------
# _is_fsdb tests
# ---------------------------------------------------------------------------

def test_is_fsdb_empty(empty_db_path, caplog):
    """An empty FSDB (only marker) should be recognised as valid."""
    assert _is_fsdb(empty_db_path) is True
    # No warning about bad scans
    assert not any("bad scan" in rec.message for rec in caplog.records)


def test_is_fsdb_non_directory(tmp_path, caplog):
    """Path that is not a directory returns False and logs an error."""
    file_path = tmp_path / "somefile"
    file_path.write_text("content")
    assert _is_fsdb(file_path) is False
    assert any("not a directory" in rec.message for rec in caplog.records)


def test_is_fsdb_missing_marker(tmp_path, caplog):
    """Directory without marker file is not a FSDB."""
    (tmp_path / "scan1").mkdir()
    assert _is_fsdb(tmp_path) is False
    assert any("marker file" in rec.message for rec in caplog.records)


def test_is_fsdb_with_valid_scan(db_with_scan):
    """FSDB containing a correctly structured scan is valid."""
    assert _is_fsdb(db_with_scan.path()) is True


def test_is_fsdb_with_extra_dir(tmp_path, caplog):
    """Extra directory listed in `extra_dirs` should be ignored."""
    # Create empty DB and add extra folder "configs"
    db_path = setup_empty_database(db_path=tmp_path)
    (db_path / "configs").mkdir()
    # Add a valid scan directory
    scan_dir = db_path / "valid_scan"
    scan_dir.mkdir()
    (scan_dir / "metadata").mkdir()
    files_json = scan_dir / "files.json"
    files_json.write_text(json.dumps({"filesets": []}))
    # Now validation should succeed despite the extra folder
    assert _is_fsdb(db_path) is True


def test_is_fsdb_invalid_scan_structure(db_with_scan, caplog):
    """A scan missing required files should cause `_is_fsdb` to return False."""
    # Remove the metadata directory of the existing scan
    scan = db_with_scan.get_scan("myscan_001")
    metadata_dir = scan.path() / "metadata"
    # Delete metadata directory to make it invalid
    for child in metadata_dir.iterdir():
        child.unlink()
    metadata_dir.rmdir()
    assert _is_fsdb(db_with_scan.path()) is False
    assert any("bad scan directories" in rec.message for rec in caplog.records)


# ---------------------------------------------------------------------------
# _is_scan_dataset tests
# ---------------------------------------------------------------------------

def test_is_scan_dataset_missing_metadata(db_with_scan):
    scan = db_with_scan.get_scan("myscan_001")
    # Remove metadata directory
    metadata = scan.path() / "metadata"
    for p in metadata.rglob("*"):
        p.unlink()
    metadata.rmdir()
    assert _is_scan_dataset(scan.path()) is False


def test_is_scan_dataset_missing_files_json(db_with_scan):
    scan = db_with_scan.get_scan("myscan_001")
    files_json = scan.path() / "files.json"
    files_json.unlink()
    assert _is_scan_dataset(scan.path()) is False


def test_is_scan_dataset_invalid_json(db_with_scan, caplog):
    scan = db_with_scan.get_scan("myscan_001")
    files_json = scan.path() / "files.json"
    files_json.write_text("not a json")
    assert _is_scan_dataset(scan.path()) is False
    assert any("Could not load `files.json`" in rec.message for rec in caplog.records)


def test_is_scan_dataset_missing_filesets_key(db_with_scan, caplog):
    scan = db_with_scan.get_scan("myscan_001")
    files_json = scan.path() / "files.json"
    files_json.write_text(json.dumps({"no_filesets": []}))
    assert _is_scan_dataset(scan.path()) is False
    assert any("Missing required 'filesets' entry" in rec.message for rec in caplog.records)


def test_is_scan_dataset_valid_without_validation(db_with_scan):
    scan = db_with_scan.get_scan("myscan_001")
    assert _is_scan_dataset(scan.path(), validate_json_fileset=False) is True


def test_is_scan_dataset_valid_with_validation(db_with_fileset, caplog):
    # The dummy DB already has a valid fileset and files.json
    scan = db_with_fileset.get_scan("myscan_001")
    assert _is_scan_dataset(scan.path(), validate_json_fileset=True) is True
    # No errors should be logged
    assert not any(rec.levelname == "ERROR" for rec in caplog.records)


def test_is_scan_dataset_invalid_fileset_json(db_with_fileset, caplog):
    # Corrupt the fileset entry so that validation fails (missing directory)
    scan = db_with_fileset.get_scan("myscan_001")
    files_json = scan.path() / "files.json"
    data = json.loads(files_json.read_text())
    # Introduce an invalid fileset id (directory missing)
    data["filesets"][0]["id"] = "nonexistent"
    files_json.write_text(json.dumps(data))
    # With fileset validation enabled, a broken fileset now flags the scan as invalid.
    assert _is_scan_dataset(scan.path(), validate_json_fileset=True) is False
    assert any("Missing fileset" in rec.message for rec in caplog.records)
    assert any("Broken fileset" in rec.message for rec in caplog.records)


def test_scan_dataset_issues_broken_fileset_on_disk(db_with_fileset):
    # A fileset listed in files.json but missing on disk is surfaced as an issue
    # only when fileset validation is enabled.
    scan = db_with_fileset.get_scan("myscan_001")
    files_json = scan.path() / "files.json"
    data = json.loads(files_json.read_text())
    data["filesets"][0]["id"] = "nonexistent"
    files_json.write_text(json.dumps(data))

    assert _scan_dataset_issues(scan.path(), validate_json_fileset=False) == []
    issues = _scan_dataset_issues(scan.path(), validate_json_fileset=True)
    assert any("Broken fileset 'nonexistent'" in issue for issue in issues)


# ---------------------------------------------------------------------------
# _scan_dataset_issues tests
# ---------------------------------------------------------------------------

def test_scan_dataset_issues_empty_db(empty_db_path):
    # An empty FSDB (no scan dirs) has no scan-level issues at the DB level; the
    # helper is scan-scoped so it should return issues for a non-scan directory.
    # Here we simply assert the helper runs and returns a list.
    assert isinstance(_scan_dataset_issues(empty_db_path), list)


def test_scan_dataset_issues_missing_metadata(db_with_scan):
    scan = db_with_scan.get_scan("myscan_001")
    metadata = scan.path() / "metadata"
    for p in metadata.rglob("*"):
        p.unlink()
    metadata.rmdir()
    issues = _scan_dataset_issues(scan.path())
    assert any("metadata" in issue for issue in issues)


def test_scan_dataset_issues_missing_files_json(db_with_scan):
    scan = db_with_scan.get_scan("myscan_001")
    files_json = scan.path() / "files.json"
    files_json.unlink()
    issues = _scan_dataset_issues(scan.path())
    assert any("files.json" in issue for issue in issues)


def test_scan_dataset_issues_empty_files_json(db_with_scan):
    """An empty (0-byte) files.json must be reported explicitly, not as a parse error."""
    scan = db_with_scan.get_scan("myscan_001")
    files_json = scan.path() / "files.json"
    files_json.write_text("")  # 0 bytes
    issues = _scan_dataset_issues(scan.path())
    assert any("empty (0 bytes)" in issue for issue in issues)
    # It must be reported as invalid
    assert _is_scan_dataset(scan.path()) is False


def test_scan_dataset_issues_invalid_json_with_error(db_with_scan):
    """Invalid JSON should carry the underlying parse error to aid debugging."""
    scan = db_with_scan.get_scan("myscan_001")
    files_json = scan.path() / "files.json"
    files_json.write_text("not a json")
    issues = _scan_dataset_issues(scan.path())
    assert any("Could not load `files.json`" in issue for issue in issues)
    assert any("Expecting value" in issue for issue in issues)


def test_scan_dataset_issues_missing_filesets_key(db_with_scan):
    scan = db_with_scan.get_scan("myscan_001")
    files_json = scan.path() / "files.json"
    files_json.write_text(json.dumps({"no_filesets": []}))
    issues = _scan_dataset_issues(scan.path())
    assert any("filesets" in issue for issue in issues)


def test_scan_dataset_issues_valid_scan(db_with_scan):
    scan = db_with_scan.get_scan("myscan_001")
    assert _scan_dataset_issues(scan.path()) == []


# ---------------------------------------------------------------------------
# _rebuild_scan_files_json tests
# ---------------------------------------------------------------------------

def test_rebuild_scan_files_json_from_dirs(db_with_scan, tmp_path):
    """Rebuilding files.json from on-disk fileset directories registers flat files."""
    scan = db_with_scan.get_scan("myscan_001")
    # Remove the existing manifest to simulate a corrupt/missing one.
    files_json = scan.path() / "files.json"
    files_json.unlink()

    # Create a real fileset directory with flat files on disk.
    fs_dir = scan.path() / "raw_fs"
    fs_dir.mkdir()
    (fs_dir / "a_rgb.jpg").write_text("x")
    (fs_dir / "b_rgb.png").write_text("x")

    new_files_json = _rebuild_scan_files_json(scan.path())
    assert new_files_json == scan.path() / "files.json"
    data = json.loads(new_files_json.read_text())
    ids = {fs["id"] for fs in data["filesets"]}
    assert "raw_fs" in ids
    raw = next(fs for fs in data["filesets"] if fs["id"] == "raw_fs")
    assert {f["file"] for f in raw["files"]} == {"a_rgb.jpg", "b_rgb.png"}


def test_rebuild_scan_files_json_skips_metadata(db_with_scan):
    """metadata directory must not be treated as a fileset during rebuild."""
    scan = db_with_scan.get_scan("myscan_001")
    data = json.loads(_rebuild_scan_files_json(scan.path()).read_text())
    ids = {fs["id"] for fs in data["filesets"]}
    assert "metadata" not in ids


def test_rebuild_scan_files_json_backs_up_existing(db_with_scan, tmp_path):
    """An existing files.json is backed up before being overwritten."""
    scan = db_with_scan.get_scan("myscan_001")
    files_json = scan.path() / "files.json"
    original = files_json.read_text()
    _rebuild_scan_files_json(scan.path())
    # The original content must still be recoverable from a backup file.
    backups = [p for p in scan.path().glob("files_*.json")]
    assert backups, "Expected a timestamped backup of the original files.json"
    assert any(Path(b).read_text() == original for b in backups)


# ---------------------------------------------------------------------------
# _is_valid_fileset tests
# ---------------------------------------------------------------------------

def test_is_valid_fileset_missing_directory(db_with_fileset, caplog):
    scan = db_with_fileset.get_scan("myscan_001")
    # Use a non‑existent fileset id
    assert _is_valid_fileset(scan.path(), "no_such_fs", []) is False
    assert any("Missing fileset" in rec.message for rec in caplog.records)


def test_is_valid_fileset_missing_files(db_with_fileset, caplog):
    scan = db_with_fileset.get_scan("myscan_001")
    # Create an empty fileset directory for a new id
    new_fs_path = scan.path() / "empty_fs"
    new_fs_path.mkdir()
    # Provide a fileset info that expects a file that does not exist
    fs_info = [{"id": "dummy", "file": "missing.png"}]
    assert _is_valid_fileset(scan.path(), "empty_fs", fs_info) is False
    assert any("Missing" in rec.message for rec in caplog.records)


def test_is_valid_fileset_all_present(db_with_fileset):
    scan = db_with_fileset.get_scan("myscan_001")
    # Use the existing fileset which already has its files
    fileset = scan.get_fileset("fileset_001")
    # Extract the files info from files.json
    files_json = scan.path() / "files.json"
    data = json.loads(files_json.read_text())
    fs_info = data["filesets"][0]["files"]
    assert _is_valid_fileset(scan.path(), fileset.id, fs_info) is True


# ---------------------------------------------------------------------------
# _fileset_files_exists tests
# ---------------------------------------------------------------------------

def test_fileset_files_exists_empty_list():
    assert _fileset_files_exists([], Path("/tmp")) == []


def test_fileset_files_exists_ignore_invalid_entries(tmp_path):
    # Create a dummy file for a valid entry
    valid_file = tmp_path / "valid.txt"
    valid_file.write_text("ok")
    fs_info = [
        {"id": "f1", "file": "valid.txt"},
        {"id": None, "file": "noid.txt"},
        {"id": "f2", "file": None},
    ]
    result = _fileset_files_exists(fs_info, tmp_path)
    # Only the first entry should be considered
    assert result == [True]


def test_fileset_files_exists_mixed(tmp_path):
    (tmp_path / "present.txt").write_text("x")
    fs_info = [
        {"id": "a", "file": "present.txt"},
        {"id": "b", "file": "missing.txt"},
    ]
    assert _fileset_files_exists(fs_info, tmp_path) == [True, False]


# ---------------------------------------------------------------------------
# _is_safe_to_delete tests
# ---------------------------------------------------------------------------

def test_is_safe_to_delete_outside_path(db_with_scan, caplog):
    # Path outside the DB should be unsafe
    outside = Path("/tmp/outside.txt")
    outside.write_text("x")
    assert _is_safe_to_delete(outside, db_with_scan.path()) is False
    assert any("not inside the FSDB" in rec.message for rec in caplog.records)


def test_is_safe_to_delete_invalid_db(tmp_path, caplog):
    # Provide a db_path that lacks marker file
    invalid_db = tmp_path / "invalid"
    invalid_db.mkdir()
    inside = invalid_db / "sub"
    inside.mkdir()
    assert _is_safe_to_delete(inside, invalid_db) is False
    assert any("path to the FSDB" in rec.message for rec in caplog.records)


def test_is_safe_to_delete_root_path(db_with_scan, caplog):
    # Trying to delete the root DB folder is disallowed; function returns False and logs error about path not inside FSDB.
    assert _is_safe_to_delete(db_with_scan.path(), db_with_scan.path()) is False
    assert any("not inside the FSDB" in rec.message for rec in caplog.records)


def test_is_safe_to_delete_valid_subpath(db_with_scan):
    scan = db_with_scan.get_scan("myscan_001")
    assert _is_safe_to_delete(scan.path(), db_with_scan.path()) is True


# ---------------------------------------------------------------------------
# Timelapse validation & path helper tests
# ---------------------------------------------------------------------------

def test_is_fsdb_with_timelapses(empty_db_path):
    # Create a timelapse directory with timelapse.json
    tl_dir = empty_db_path / "tl_001"
    tl_dir.mkdir()
    (tl_dir / TIMELAPSE_MARKER_FILE_NAME).write_text(json.dumps({"id": "tl_001", "created_at": "2026-09-03T12:00:00Z"}))

    # Empty timelapse container is valid in FSDB
    assert _is_fsdb(empty_db_path) is True

    # Add a valid child scan in timelapse
    child_scan = tl_dir / "tl_001_0"
    child_scan.mkdir()
    (child_scan / "metadata").mkdir()
    (child_scan / "files.json").write_text(json.dumps({"filesets": []}))

    assert _is_fsdb(empty_db_path) is True

    # Add an invalid child scan in timelapse
    bad_child_scan = tl_dir / "tl_001_1"
    bad_child_scan.mkdir()
    # Missing metadata dir and files.json
    assert _is_fsdb(empty_db_path) is False


def test_path_helpers_timelapse(db_with_scan, tmp_path):
    # Test _timelapse_path and _timelapse_marker
    tl_path = _timelapse_path(tmp_path, "tl_test")
    assert tl_path == (tmp_path / "tl_test").resolve()
    marker = _timelapse_marker(tl_path)
    assert marker == (tmp_path / "tl_test" / TIMELAPSE_MARKER_FILE_NAME).resolve()

    # Test _scan_path without timelapse
    scan = db_with_scan.get_scan("myscan_001")
    assert _scan_path(scan) == (db_with_scan.basedir / "myscan_001").resolve()

    # Test _scan_path with timelapse metadata
    scan.metadata = {"timelapse": {"id": "tl_test", "index": 0}}
    assert _scan_path(scan) == (db_with_scan.basedir / "tl_test" / "myscan_001").resolve()
