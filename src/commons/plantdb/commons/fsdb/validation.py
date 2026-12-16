#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
# Python File System Validation Module

A utility module that provides essential validation functions for file system operations and identifier naming conventions.
This module ensures data integrity and safe operations when working with file system databases (FSDB) and identifiers.

## Key Features

- Identifier validation with comprehensive checks for naming conventions
- File system database (FSDB) validation
- Safe deletion verification for file system paths
- Detailed logging of validation failures
- Support for both string and Path objects for file system operations

## Usage Examples

```python
>>> from plantdb.commons.fsdb.validation import _is_valid_id, _is_fsdb, _is_safe_to_delete
>>> from pathlib import Path

>>> # Validate an identifier
>>> result = _is_valid_id("valid_name-123")  # Returns True
>>> result = _is_valid_id("invalid/name")    # Returns False

>>> # Check if a path is an FSDB database
>>> db_path = Path("/path/to/database")
>>> is_db = _is_fsdb(db_path)

>>> # Verify if a path is safe to delete
>>> path_to_delete = Path("/path/to/database/subfolder")
>>> is_safe = _is_safe_to_delete(path_to_delete)
```
"""

import re
from pathlib import Path

from .path_helpers import MARKER_FILE_NAME
from .path_helpers import TIMELAPSE_MARKER_FILE_NAME
from ..log import get_logger

logger = get_logger(__name__)

# Identifier naming rules shared by scans, filesets, files and timelapses.
# Constraints: ASCII only, no dots, first character must be alphanumeric, and a hard length cap.
MAX_ID_LENGTH = 128
VALID_ID_RE = re.compile(r'^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$')  # Compiled once at import time


def _is_valid_id(name: str) -> bool:
    """Checks the validity of a given identifier name.

    This function validates whether the provided ``name`` is a valid identifier
    by ensuring it is a non-empty string of at most ``MAX_ID_LENGTH`` (128)
    characters, made only of ASCII alphanumeric characters, underscores and
    dashes, and that it starts with an alphanumeric character. Disallowing a
    leading separator avoids hidden (dot-prefixed) filesystem entries and keeps
    the identifier safe to use as a path component.

    Parameters
    ----------
    name : str
        The identifier name to be validated.

    Returns
    -------
    bool
        ``True`` if the name is valid, otherwise ``False``.
    """
    # Check if the name is a string
    if not isinstance(name, str):
        logger.error(f"Given name is not a string: '{name}'")
        return False

    # Check if the string is empty
    if not name:
        logger.error(f"Given name is empty!")
        return False
    # Check if the string is too long (hard cap keeps paths short)
    if len(name) > MAX_ID_LENGTH:
        logger.error(f"Given name is too long (current={len(name)}; max={MAX_ID_LENGTH}): '{name}'")
        return False

    # Single precompiled regex validates, in one pass, both the first character
    # (must be alphanumeric) and the remaining character set / total length.
    if not VALID_ID_RE.match(name):
        logger.error(f"Given name contains invalid characters: '{name}'.")
        logger.info("Only ASCII alphanumeric characters, underscores and dashes are allowed, "
                    "and the name must start with an alphanumeric character.")
        return False

    return True


def _is_fsdb(path, validate_json_fileset=False, extra_dirs: list[str] = ['configs']) -> bool:
    """Test if the given path is indeed an FSDB database.

    Do it by checking the presence of the ``MARKER_FILE_NAME`` and validating
    the directory structure to ensure it's a complete FSDB.

    Parameters
    ----------
    path : str or pathlib.Path
        A path to test as a valid FSDB database.
    validate_json_fileset : bool
        A boolean flag to enable the validation of the filesets defined in the scan's `files.json`.
    extra_dirs : list of str
        A list of directory names that can reside at the root of the filesystem database without trowing an error.
        Defaults to ``['configs']``.

    Returns
    -------
    bool
        ``True`` if an FSDB database, else ``False``.

    Examples
    --------
    >>> from plantdb.commons.fsdb.validation import _is_fsdb
    >>> from plantdb.commons.test_database import setup_empty_database
    >>> from plantdb.commons.test_database import setup_test_database
    >>> path = setup_empty_database()  # initialize an empty FSDB in the temporary directory
    >>> print(path)
    /tmp/ROMI_DB_...
    >>> print([path.name for path in path.iterdir()])  # only the 'marker' file is created
    ['romidb']
    >>> _is_fsdb(path)
    True
    >>> path = setup_test_database('real_plant', None)  # initialize an FSDB in the temporary directory with a test dataset
    >>> print(path)
    /tmp/ROMI_DB_...
    >>> print([path.name for path in path.iterdir()])  # database with a single dataset
    ['romidb', 'real_plant', 'groups.json', 'users.json', '.locks']
    >>> _is_fsdb(path)
    True
    """
    path = Path(path)
    # Check if the path is a directory
    if not path.is_dir():
        logger.error("The provided path is not a directory.")
        return False

    # Check if the marker file exists (original check)
    marker_path = path / MARKER_FILE_NAME
    if not marker_path.is_file():
        logger.error(f"The given path does not contain the required marker file '{MARKER_FILE_NAME}'.")
        return False

    # Check for at least one scan directory with proper structure
    scan_dirs = [f for f in path.iterdir() if f.is_dir() and not f.name.startswith('.')]
    # If no scan directories, it's an empty FSDB
    if not scan_dirs:
        logger.warning(f"The FSDB at '{path}' is empty.")
        return True  # Still valid as an empty FSDB

    bad_dir = []
    # Check if the scan directories have the required structure
    for scan_dir in scan_dirs:
        if scan_dir.name in extra_dirs:
            continue  # skip the verification for any folder declared as "extra"
        if (scan_dir / TIMELAPSE_MARKER_FILE_NAME).is_file():
            # It is a timelapse container: validate child scan directories
            child_dirs = [c for c in scan_dir.iterdir() if c.is_dir() and not c.name.startswith('.')]
            for child_dir in child_dirs:
                if child_dir.name in extra_dirs:
                    continue
                if not _is_scan_dataset(child_dir, validate_json_fileset):
                    bad_dir.append((child_dir, _scan_dataset_issues(child_dir, validate_json_fileset)))
        else:
            if not _is_scan_dataset(scan_dir, validate_json_fileset):
                bad_dir.append((scan_dir, _scan_dataset_issues(scan_dir, validate_json_fileset)))

    if len(bad_dir) > 0:
        logger.warning(f"Found {len(bad_dir)} bad scan directories in FSDB database at: {path}")
        # Report the specific reason(s) for each bad scan to make debugging explicit.
        for bad_scan, reasons in bad_dir:
            logger.warning(f"Bad scan directory: {bad_scan}")
            for reason in reasons:
                logger.warning(f"  - {reason}")
        logger.info("Use the `fsdb_healthcheck` CLI script to diagnose and fix this.")

    return not bad_dir


def _scan_dataset_issues(scan_path, validate_json_fileset=False) -> list[str]:
    """Return a list of human-readable reasons why the given path is not a valid FSDB scan dataset.

    An empty list means the path is a valid scan dataset. Each non-empty element describes a
    distinct structural problem (e.g. a missing `metadata` directory, an empty or unparsable
    `files.json`, a missing `filesets` key, or a broken fileset).

    Parameters
    ----------
    scan_path : str or pathlib.Path
        A path to test as a valid FSDB scan dataset.
    validate_json_fileset : bool
        A boolean flag to enable the validation of the filesets defined in the scan's `files.json`.

    Returns
    -------
    list of str
        A list of reasons why the scan dataset is invalid; empty if it is valid.

    See Also
    --------
    plantdb.commons.fsdb.validation._is_scan_dataset
    """
    import json

    scan_path = Path(scan_path)
    issues = []

    # Check for required subdirectories
    metadata_dir = scan_path / "metadata"
    if not metadata_dir.is_dir():
        issues.append(f"Missing required 'metadata' directory in '{scan_path.name}'.")

    # Check if scan directory contains `files.json`
    files_json_path = scan_path / "files.json"
    if not files_json_path.is_file():
        issues.append(f"Missing required `files.json` in '{scan_path.name}'.")
    elif files_json_path.stat().st_size == 0:
        # Empty file: `json.load` would raise a confusing "Expecting value" error.
        issues.append(f"`files.json` in '{scan_path.name}' is empty (0 bytes).")
    else:
        # Try to parse files.json to ensure it's valid
        try:
            with open(files_json_path, 'r') as f:
                files_data = json.load(f)
        except (json.JSONDecodeError, IOError) as e:
            # If files.json is not valid JSON or cannot be read, report the parse error to help debugging.
            issues.append(f"Could not load `files.json` from '{scan_path.name}': {e}")
        else:
            # Check if files.json has the expected structure
            if "filesets" not in files_data:
                issues.append(f"Missing required 'filesets' entry in `files.json` for '{scan_path.name}'.")

            if validate_json_fileset:
                for fs in files_data.get("filesets", []):
                    # Validate each fileset defined in files.json. If one is broken
                    # (missing dir or missing files), surface it as an issue so the scan
                    # is flagged invalid and the reason is reported.
                    if not _is_valid_fileset(scan_path, fs["id"], fs['files']):
                        issues.append(f"Broken fileset '{fs['id']}' in '{scan_path.name}'.")

    return issues


def _is_scan_dataset(scan_path, validate_json_fileset=False) -> bool:
    """Test if the given path is an FSDB dataset.

    Parameters
    ----------
    scan_path : str or pathlib.Path
        A path to test as a valid FSDB scan dataset.
    validate_json_fileset : bool
        A boolean flag to enable the validation of the filesets defined in the scan's `files.json`.

    Returns
    -------
    bool
        ``True`` if the path is an FSDB scan dataset, else ``False``.

    See Also
    --------
    plantdb.commons.fsdb.validation._scan_dataset_issues
    """
    issues = _scan_dataset_issues(scan_path, validate_json_fileset)
    for issue in issues:
        logger.error(issue)
    return not issues


def _is_valid_fileset(scan_path, fileset_id, fs_info) -> bool:
    """Check if a given fileset ID corresponds to a valid fileset in the scan.

    A valid fileset must:
    1. Be defined in the scan's files.json registry
    2. Have the required files present

    Parameters
    ----------
    scan_path : str or pathlib.Path
        A path to test as a valid FSDB scan dataset.
    fileset_id : str
        The ID of the fileset to check.
    fs_info : list
        The list of files from the fileset to check.

    Returns
    -------
    bool
        ``True`` if the fileset is valid, ``False`` otherwise.
    """
    fs_path = scan_path / fileset_id
    if not fs_path.is_dir():
        logger.error(f"Missing fileset '{fileset_id}' defined in `files.json` for '{scan_path}'.'")
        return False

    # Check that all required files exist
    file_exists = _fileset_files_exists(fs_info, fs_path)
    if all(file_exists):
        return True
    else:
        logger.error(f"Missing {len(file_exists) - sum(file_exists)} files in '{fileset_id}' for '{scan_path}'.")
        return False


def _fileset_files_exists(fs_info, fs_path) -> list[bool]:
    """Check that all required files exist."""
    file_exists = []
    for file_info in fs_info:
        file_id = file_info.get("id")
        file_name = file_info.get("file")

        if file_id and file_name:
            # Construct the path to the file
            file_path = fs_path / file_name
            if not file_path.is_file():
                file_exists.append(False)
            else:
                file_exists.append(True)

    return file_exists


def _is_safe_to_delete(path, db_path) -> bool:
    """Tests if a given path is safe to delete.

    Parameters
    ----------
    path : str or pathlib.Path
        A path to test for safe deletion.
    db_path : str or pathlib.Path
        The path to the FSDB database to delete the path from.

    Returns
    -------
    bool
        ``True`` if the path is safe to delete, else ``False``.

    Notes
    -----
    A path is safe to delete only if it's a subfolder or a file of an FSDB.

    Examples
    --------
    >>> from plantdb.commons.test_database import test_database
    >>> from plantdb.commons.fsdb.validation import _is_safe_to_delete
    >>> db = test_database('all', no_auth=True)
    >>> db.connect()
    >>> scan = db.get_scan('real_plant')
    >>> _is_safe_to_delete(scan.path(), db.path())
    >>> db.disconnect()
    """
    path = Path(path).resolve()
    db_path = Path(db_path).resolve()

    if db_path not in path.parents:
        logger.error(f"The provided path '{path}' is not inside the FSDB '{db_path}'.")
        return False

    # Ensure the provided db_path is a valid FSDB
    if not _is_fsdb(db_path):
        logger.error(f"The provided path to the FSDB '{db_path}' is not valid.")
        return False

    # A path is safe to delete if it is a subdirectory (or file) within the db_path
    # and not the db_path itself.
    if path == db_path:
        logger.error(f"The provided path to delete '{path}' is the root FSDB directory; deletion is not allowed.")
        return False

    return True
