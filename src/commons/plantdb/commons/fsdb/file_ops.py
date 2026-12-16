#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
# File Operations Module

A comprehensive module for managing file system operations in a hierarchical database structure, providing functionality for loading, storing, and manipulating scans, filesets, and individual files in a structured database environment.

## Key Features

- **Scan Management**: Load and manipulate scan data structures with associated metadata
- **Fileset Handling**: Create, load, and delete filesets with their corresponding files and metadata
- **File Operations**: Manage individual files within filesets, including metadata handling
- **Directory Structure Management**: Create and maintain hierarchical directory structures for scans and filesets
- **Metadata Management**: Load and store metadata for scans, filesets, and individual files
- **Error Handling**: Comprehensive error checking and logging for file operations
- **Data Serialization**: JSON-based serialization for storing and loading data structures

## Usage Examples

```python
>>> from plantdb.commons.fsdb.file_ops import _load_scans,_make_scan, _store_scan, _delete_scan
>>> from plantdb.commons.test_database import test_database
>>> # Initialize the database (creates base directory if needed)
>>> db = test_database(no_auth=True)
>>> db.connect()
>>> # Load all scans
>>> scans = _load_scans(db)
>>> # Create and store a new scan
>>> scan = db.create_scan("scan_001")
>>> _make_scan(scan)
PosixPath('/tmp/ROMI_DB_sgqmij8t/scan_001')
>>> _store_scan(scan)
>>> # Delete a scan
>>> _delete_scan(scan)
```
"""

import json
from pathlib import Path
from typing import Any
from typing import TYPE_CHECKING

from send2trash import send2trash
from tqdm import tqdm

from .exceptions import FileNotFoundError
from .exceptions import ScanNotFoundError
from .metadata import _load_file_metadata
from .metadata import _load_fileset_metadata
from .metadata import _load_metadata
from .metadata import _load_scan_metadata
from .path_helpers import TIMELAPSE_MARKER_FILE_NAME
from .path_helpers import _file_metadata_path
from .path_helpers import _file_path
from .path_helpers import _fileset_metadata_json_path
from .path_helpers import _fileset_metadata_path
from .path_helpers import _fileset_path
from .path_helpers import _scan_json_file
from .path_helpers import _scan_measures_path
from .path_helpers import _scan_path
from .path_helpers import _timelapse_marker
from .path_helpers import _timelapse_path
from .serialization import _parse_file
from .serialization import _parse_fileset
from .serialization import _scan_to_dict
from .validation import _is_safe_to_delete
from .validation import _is_scan_dataset
from .validation import _is_valid_fileset
from ..log import get_logger
from ..utils import backup_file
from ..utils import iso_date_now

# ----------------------------------------------------------------------
# NOTE: The following imports are only needed for type‑checking / IDE hints.
# Importing them at runtime creates a circular dependency with `core.py`.
# By guarding them with `TYPE_CHECKING` we keep static‑type information
# without executing the import when the module is loaded.
# ----------------------------------------------------------------------
if TYPE_CHECKING:
    from .core import FSDB
    from .core import Scan
    from .core import Fileset
    from .core import File
# ----------------------------------------------------------------------

logger = get_logger(__name__)


def _discover_scan_paths(db: 'FSDB') -> dict[str, Path]:
    """Discover valid scan directories without loading their content.

    Walks the database root, descends timelapse containers, and keeps only the
    candidate directories that pass ``_is_scan_dataset`` (metadata directory and
    ``files.json`` structure). Per-file metadata is never read, which makes this
    the cheap half of :func:`_load_scans`.

    Parameters
    ----------
    db : plantdb.commons.fsdb.core.FSDB
        The PlantDB filesystem database instance to scan.

    Returns
    -------
    dict[str, pathlib.Path]
        Dictionary mapping each valid scan identifier to its resolved directory path.
    """
    scans: dict[str, Path] = {}
    bad_scans = set()
    dir_names = [d for d in db.path().iterdir() if d.is_dir() and not d.name.startswith('.')]
    for dir_name in dir_names:
        if (dir_name / TIMELAPSE_MARKER_FILE_NAME).is_file():
            # Timelapse container directory: discover member scans
            candidates = [c for c in dir_name.iterdir() if c.is_dir() and not c.name.startswith('.')]
        else:
            candidates = [dir_name]
        for candidate in candidates:
            if _is_scan_dataset(candidate, validate_json_fileset=False):
                scans[candidate.name] = candidate.resolve()
            else:
                label = f"{dir_name.name}/{candidate.name}" if candidate != dir_name else dir_name.name
                bad_scans.add(label)

    if bad_scans:
        logger.info(f"Found {len(bad_scans)} bad scans: {', '.join(sorted(bad_scans))}")
    return scans


def _load_scans(db: 'FSDB', updates_files_json: bool = False) -> dict[str, 'Scan']:
    """Load all scans from a PlantDB filesystem database.

    This internal helper iterates over the sub‑directories of the database path and attempts to instantiate
    a `Scan` for each directory that follows the expected naming convention.
    If a subdirectory is a timelapse container (contains `timelapse.json`), its child scan directories
    are loaded as member scans in the flat scan mapping.
    Directories that cannot be loaded are skipped and reported via the logger.

    Parameters
    ----------
    db : plantdb.commons.fsdb.core.FSDB
        The PlantDB filesystem database instance from which scans should be loaded.
    updates_files_json : bool
        A boolean flag indicating whether to update the ``files.json`` when entries are not found on drive.

    Returns
    -------
    dict[str, plantdb.commons.fsdb.core.Scan]
        Dictionary mapping each successfully loaded scan name to its corresponding `Scan` instance.
        If no scan directories are present, an empty dictionary is returned.

    Raises
    ------
    OSError
        If the database path cannot be accessed (_e.g._, due to permission issues or the path not existing).

    Notes
    -----
    * Hidden directories (names starting with ``'.'``) are ignored.
    * Scans that fail to load are collected in ``bad_scans`` and reported at *INFO* level via the logger.
    * The function returns an empty dictionary rather than ``None`` when no
      scans are found, which simplifies downstream handling.

    See Also
    --------
    _load_scan : Loads a single scan directory into a ``Scan`` object.
    _load_scan_at : Loads a scan from a specific directory path into a ``Scan`` object.

    Examples
    --------
    >>> from plantdb.commons.fsdb.core import FSDB
    >>> from plantdb.commons.test_database import dummy_db
    >>> from plantdb.commons.fsdb.file_ops import _load_scans
    >>> db = dummy_db()
    >>> db.create_scan("007")
    >>> db.create_scan("111")
    >>> scans = _load_scans(db)
    >>> print([(scan_id, scan.id) for scan_id, scan in scans.items()])
    [('007', '007'), ('111', '111')]
    >>> db.disconnect()
    """
    # Discover valid scan directories without reading their content:
    scan_paths = _discover_scan_paths(db)

    # Load each discovered scan:
    scans = {}
    for scan_id, scan_path in tqdm(scan_paths.items(), unit="scan"):
        scan = _load_scan_at(db, scan_path, updates_files_json)
        if scan is not None:
            scans[scan.id] = scan
        else:
            logger.info(f"Failed to load scan '{scan_id}' from '{scan_path}'")

    return scans


def _load_scan_at(db: 'FSDB', scan_path: Path | str, updates_files_json: bool = False) -> 'Scan | None':
    """Load a single scan from an explicit filesystem directory path.

    Parameters
    ----------
    db : plantdb.commons.fsdb.core.FSDB
        The filesystem database instance from which the scan should be loaded.
    scan_path : str or pathlib.Path
        The explicit directory path of the scan.
    updates_files_json : bool
        A boolean flag indicating whether to update the ``files.json`` when entries are not found on drive.

    Returns
    -------
    plantdb.commons.fsdb.core.Scan | None
        The loaded ``Scan`` object if the scan directory is a valid scan dataset; otherwise ``None``.
    """
    from plantdb.commons.fsdb.core import Scan
    from plantdb.commons.fsdb.core import Fileset

    scan_path = Path(scan_path).resolve()
    if not _is_scan_dataset(scan_path, validate_json_fileset=False):
        return None
    parts = scan_path.relative_to(db.path()).parts
    tl_id = parts[-2] if len(parts) > 1 else None
    scan_id = parts[-1]

    scan = Scan(db, scan_id, timelapse_id=tl_id)
    # Load scan metadata first so that _scan_path(scan) can resolve nested paths if timelapse metadata is present
    scan.metadata = _load_scan_metadata(scan)

    # Backward compatibility with pre-2026 legacy metadata in images.json
    img_fs_path = _fileset_metadata_path(Fileset(scan, 'images'))
    if img_fs_path.exists():
        img_fs_md = _load_metadata(img_fs_path)
        for md_key in ['object', 'hardware', 'acquisition_date']:
            if scan.metadata.get(md_key, {}) == {}:
                scan.metadata.update({md_key: img_fs_md.get(md_key, {})})

    # Try to load the filesets and their files
    scan.filesets, needs_update = _load_scan_filesets(scan)
    if needs_update and updates_files_json:
        files_json = _scan_json_file(scan)
        backup_file(files_json)
        _store_scan(scan)

    # Try to list the scan's configs
    scan.configs = _list_scan_configs(scan)
    # Try to load the scan's manual measure, if any
    scan.measures = _load_scan_measures(scan)

    return scan


def _load_scan(db: 'FSDB', scan_id: str, updates_files_json: bool = False) -> 'Scan | None':
    """Load a single scan from the filesystem database.

    This internal helper retrieves the scan identified by ``scan_id`` from the
    ``db`` instance, attempts to populate its filesets, metadata and manual
    measures, and returns the fully populated ``Scan`` object.
    If the scan directory does not exist, ``None`` is returned.

    Parameters
    ----------
    db : plantdb.commons.fsdb.core.FSDB
        The filesystem database instance from which the scan should be loaded.
    scan_id : str
        Identifier of the scan to load.
        Must correspond to a directory name inside the database's scan root or inside a timelapse container.
    updates_files_json : bool
        A boolean flag indicating whether to update the ``files.json`` when entries are not found on drive.

    Returns
    -------
    plantdb.commons.fsdb.core.Scan | None
        The loaded ``Scan`` object if the scan directory exists; otherwise ``None``.

    See Also
    --------
    _load_scans : Load all scans from a database.
    _load_scan_at : Load a scan from an explicit directory path.
    _scan_path : Compute the filesystem path of a given scan.
    _load_scan_filesets : Load filesets belonging to a scan.
    _load_scan_metadata : Load metadata associated with a scan.
    _load_scan_measures : Load manual measures for a scan.

    Examples
    --------
    >>> from plantdb.commons.fsdb.core import FSDB
    >>> from plantdb.commons.test_database import dummy_db
    >>> from plantdb.commons.fsdb.file_ops import _load_scan
    >>> db = dummy_db()
    >>> db.connect()
    >>> _ = db.create_scan("007")
    >>> scan = _load_scan(db, scan.id)
    >>> print(scan.id)
    007
    >>> db.disconnect()
    """
    flat_path = Path(db.basedir) / scan_id
    if flat_path.is_dir():
        return _load_scan_at(db, flat_path, updates_files_json)

    # Search in timelapse containers
    if hasattr(db, "path") and db.path().is_dir():
        for d in db.path().iterdir():
            if d.is_dir() and not d.name.startswith('.') and (d / TIMELAPSE_MARKER_FILE_NAME).is_file():
                nested_path = d / scan_id
                if nested_path.is_dir():
                    return _load_scan_at(db, nested_path, updates_files_json)

    return None


def _load_dummy_fileset(scan: 'Scan') -> dict[str, 'Fileset']:
    """Create lightweight "dummy" filesets from a scan by populating only file paths.

    This function creates a more efficient representation of filesets by avoiding
    the creation of full File objects. Instead, it populates the filesets with
    direct file paths, which requires less processing and memory. This is useful
    for operations that only need to know which files exist without requiring
    their full metadata or content.

    Parameters
    ----------
    scan : plantdb.commons.fsdb.core.Scan
        The scan object containing filesets to be loaded in dummy mode.
        Used to access the scan's directory path.

    Returns
    -------
    dict
        A dictionary mapping fileset IDs to their corresponding Fileset objects.
        Each Fileset's `files` attribute contains paths instead of File objects.

    Notes
    -----
    - This function modifies the standard behavior of Fileset objects by storing
      pathlib.Path objects in the `files` attribute instead of File objects.
    - The resulting filesets are not suitable for operations that require full
      File objects with their metadata.
    - The leading underscore indicates this is an internal function not meant
      for general use outside the module.

    Examples
    --------
    >>> from plantdb.commons.fsdb.core import Scan
    >>> scan = Scan(db, "my_scan_id")
    >>> filesets = _load_dummy_fileset(scan)
    >>> # Access files as paths, not as File objects
    >>> for fs_id, fileset in filesets.items():
    ...     print(f"Fileset {fs_id} contains {len(fileset.files)} files")
    ...     for file_path in fileset.files:
    ...         print(f"  - {file_path.name}")
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    from plantdb.commons.fsdb.core import Fileset
    filesets = {}  # Dictionary to store filesets indexed by their IDs

    # Iterate through directories in the scan path, each directory corresponds to a fileset ID
    for fs_id in scan.path().iterdir():
        # Create a Fileset object for the current ID
        fs = Fileset(scan, fs_id)

        # Directly populate the files attribute with paths instead of File objects
        # This creates a "dummy" fileset with minimal processing
        fs.files = list(fs.path().iterdir())

        # Store the fileset in dictionary using its ID as key
        filesets[fs_id] = fs

    return filesets


def _load_scan_filesets(scan: 'Scan') -> tuple[dict[str, 'Fileset'] | None, bool]:
    """Load the ``Fileset`` mapping from given `scan` dataset and return them as a dict.

    Load the list of filesets using "filesets" top-level entry from ``files.json``.

    Parameters
    ----------
    scan : plantdb.commons.fsdb.core.Scan
        The instance to use to get the list of ``Fileset``.

    Returns
    -------
    dict or None
        A dictionary where keys are `fsid` (id of the filesets) and values are the `Fileset` instances.
        May be ``None` if the filesets could not be loaded.
    bool
        A boolean indicating whether to update the scan's ``files.json``.

    See Also
    --------
    plantdb.commons.fsdb._scan_files_json
    plantdb.commons.fsdb._load_scan_filesets

    Notes
    -----
    May delete a fileset if unable to load it!

    Examples
    --------
    >>> from plantdb.commons.fsdb.core import FSDB
    >>> from plantdb.commons.test_database import dummy_db
    >>> from plantdb.commons.fsdb.file_ops import _load_scan_filesets
    >>> db = dummy_db(with_fileset=True)
    >>> db.connect()
    >>> scan = db.get_scan("myscan_001")
    >>> filesets = _load_scan_filesets(scan)
    >>> print(filesets)
    {'fsid_001': <plantdb.commons.fsdb.core.Fileset object at 0x7fa0122232d0>}
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    filesets = {}
    # Get the path to the `files.json` associated with the `scan`:
    files_json = _scan_json_file(scan)
    # Load it:
    with files_json.open(mode="r") as f:
        structure = json.load(f)

    # Inform `_load_scan` to update the `files.json` associated with the `scan`
    needs_update = False

    # Get the list of info (dict) about the filesets
    filesets_info = structure["filesets"]
    if isinstance(filesets_info, list):
        for fileset_info in filesets_info:
            try:
                fileset, _needs_update = _load_fileset(scan, fileset_info)
            except Exception as e:
                logger.error(e)
                needs_update = True
            else:
                needs_update = needs_update or _needs_update
                filesets[fileset.id] = fileset
    else:
        logger.error(f"Could not load a list of filesets for scan '{scan.id}' from: '{files_json}'")
        return None, True

    return filesets, needs_update


def _load_fileset(scan: 'Scan', fileset_info: dict[str, str | list]) -> tuple['Fileset | None', bool]:
    """Load a fileset and set its attributes.

    Parameters
    ----------
    scan : plantdb.commons.fsdb.core.Scan
        The scan object to use to get the list of ``fsdb.core.Fileset``
    fileset_info: dict
        Dictionary with the fileset id and listing its files, ``{'files': [], 'id': str}``.

    Returns
    -------
    plantdb.commons.fsdb.core.Fileset | None
        A fileset with its ``files`` & ``metadata`` attributes restored.
    bool
        A boolean indicating whether to update the scan's ``files.json``.

    Examples
    --------
    >>> import json
    >>> from plantdb.commons.test_database import dummy_db
    >>> from plantdb.commons.fsdb.file_ops import _load_fileset
    >>> from plantdb.commons.fsdb.file_ops import _scan_json_file
    >>> db = dummy_db(with_file=True)
    >>> db.connect()
    >>> scan = db.get_scan("myscan_001")
    >>> json_path = _scan_json_file(scan)
    >>> with json_path.open(mode="r") as f: structure = json.load(f)
    >>> filesets_info = structure["filesets"]
    >>> fs = _load_fileset(scan, filesets_info[0])
    >>> print(fs.id)
    fileset_001
    >>> print([f.id for f in files])
    ['dummy_image', 'test_image', 'test_json']
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    _is_valid_fileset(scan.path(), fileset_info['id'], fileset_info['files'])
    fileset = _parse_fileset(scan, fileset_info)
    fileset.files, needs_update = _load_fileset_files(fileset, fileset_info)
    fileset.metadata = _load_fileset_metadata(fileset)
    return fileset, needs_update


def _load_fileset_files(fileset: 'Fileset', fileset_info: dict[str, str | list]) -> tuple[dict[str, 'File'], bool]:
    """Load the list of ``File`` from given `fileset`.

    Parameters
    ----------
    fileset : plantdb.commons.fsdb.core.Fileset
        The instance to use to get the list of ``File``.
    fileset_info : dict
        Dictionary with the fileset id and listing its files, ``{'files': [], 'id': str}``.

    Returns
    -------
    dict
        The file ID indexed dictionary of ``File`` found in the `fileset`.
    bool
        A boolean indicating whether to update the scan's ``files.json``.

    See Also
    --------
    plantdb.commons.fsdb._load_file

    Notes
    -----
    May delete a file if unable to load it!

    Examples
    --------
    >>> import json
    >>> from plantdb.commons.fsdb.serialization import _parse_fileset
    >>> from plantdb.commons.fsdb.core import FSDB
    >>> from plantdb.commons.test_database import dummy_db
    >>> from plantdb.commons.fsdb.file_ops import _scan_json_file,  _load_fileset_files
    >>> db = dummy_db(with_fileset=True, with_file=True)
    >>> db.connect()
    >>> scan = db.get_scan("myscan_001")
    >>> json_path = _scan_json_file(scan)
    >>> with json_path.open(mode="r") as f: structure = json.load(f)
    >>> filesets_info = structure["filesets"]
    >>> fileset = _parse_fileset(scan.db, scan, filesets_info[0])
    >>> files = _load_fileset_files(fileset, filesets_info[0])
    >>> print([f.id for f in files])
    ['dummy_image', 'test_image', 'test_json']
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    files: dict[str, File] = {}
    files_info = fileset_info.get("files", None)

    # Inform `_load_fileset` to update the `files.json` associated with the `scan`
    needs_update = False

    if isinstance(files_info, list):
        for idx, file_info in enumerate(files_info):
            try:
                file = _load_file(fileset, file_info)
            except Exception as e:
                logger.error(e)
                needs_update = True
            else:
                files[file.id] = file
    else:
        raise IOError(f"Expected a list of files in `files.json` from dataset '{fileset.scan.id}'!")

    return files, needs_update


def _load_file(fileset: 'Fileset', file_info: dict[str, str]) -> 'File':
    """Get a ``File`` instance for given `fileset` using provided `file_info`.

    Parameters
    ----------
    fileset : plantdb.commons.fsdb.core.Fileset
        The instance to associate the returned ``File`` to.
    file_info : dict
        Dictionary with the file 'id' and 'file' entries, ``{'file': str, 'id': str}``.

    Returns
    -------
    plantdb.commons.fsdb.core.File
        The `File` instance with metadata.

    See Also
    --------
    plantdb.commons.fsdb._parse_file
    plantdb.commons.fsdb._load_file_metadata

    Examples
    --------
    >>> import json
    >>> from plantdb.commons.fsdb.serialization import _parse_fileset
    >>> from plantdb.commons.fsdb.core import FSDB
    >>> from plantdb.commons.test_database import dummy_db
    >>> from plantdb.commons.fsdb.file_ops import _scan_json_file, _load_file
    >>> db = dummy_db(with_fileset=True, with_file=True)
    >>> db.connect()
    >>> scan = db.get_scan("myscan_001")
    >>> fileset = scan.get_fileset("fileset_001")
    >>> json_path = _scan_json_file(scan)
    >>> with json_path.open(mode="r") as f: structure = json.load(f)
    >>> filesets_info = structure["filesets"]
    >>> files_info = filesets_info[0]["files"]
    >>> file = _load_file(fileset, files_info[0])
    >>> print(type(file))
    <class 'plantdb.commons.fsdb.core.File'>
    >>> print(file.id)
    dummy_image
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    file = _parse_file(fileset, file_info)
    file.metadata = _load_file_metadata(file)
    return file


def _list_scan_configs(scan: 'Scan') -> dict[str, Path]:
    """List path to all TOML configuration files associated with a scan.

    This helper iterates over every ``*.toml`` file located in the supplied *scan* directory.
    Each file location and stored in a dictionary keyed by the file stem.

    Parameters
    ----------
    scan : plantdb.commons.fsdb.core.Scan
        The instance to use to list the configuration files.

    Returns
    -------
    dict[str, pathlib.Path]
        Mapping from the stem of each TOML file to the parsed configuration dictionary.
        If a file could not be read, the value will be ``None``.

    See Also
    --------
    _scan_path : Resolve a scan identifier to a filesystem path.

    Examples
    --------
    >>> from plantdb.commons.test_database import test_database
    >>> from plantdb.commons.fsdb.core import Scan
    >>> from plantdb.commons.fsdb.file_ops import _list_scan_configs
    >>> db = test_database(no_auth=True)
    >>> db.connect()
    >>> scan = Scan(db, 'real_plant_analyzed')
    >>> configs = _list_scan_configs(scan)
    >>> sorted(configs.keys())
    ['pipeline', 'scan']
    >>> print(configs['scan'])
    PosixPath('/tmp/ROMI_DB_hicfekb9/real_plant_analyzed/scan.toml')
    """
    path = _scan_path(scan)
    toml_files = path.glob("*.toml")

    configs = {}
    for toml_file in toml_files:
        configs[toml_file.stem] = toml_file

    return configs


def _load_measures(path: str | Path) -> dict[str, Any]:
    """Load a measure dictionary from a JSON file.

    Parameters
    ----------
    path : str or pathlib.Path
        The path to the file containing the measure to load.

    Returns
    -------
    dict
        The measure dictionary.

    Raises
    ------
    IOError
        If the data returned by ``json.load`` is not a dictionary.

    Examples
    --------
    >>> from plantdb.commons.test_database import test_database
    >>> from plantdb.commons.fsdb.file_ops import _load_scan_measures
    >>> db = test_database('all', no_auth=True)
    >>> db.connect()
    >>> scan = db.get_scan('real_plant')
    >>> _load_measures(scan.path()/"measures.json")
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    return _load_metadata(path)


def _load_scan_measures(scan: 'Scan') -> dict[str, Any]:
    """Load the measures for a dataset.

    Parameters
    ----------
    scan : plantdb.commons.fsdb.core.Scan
        The dataset to load the measures for.

    Returns
    -------
    dict
        The measures' dictionary.

    Examples
    --------
    >>> from plantdb.commons.test_database import test_database
    >>> from plantdb.commons.fsdb.file_ops import _load_scan_measures
    >>> db = test_database('all', no_auth=True)
    >>> db.connect()
    >>> scan = db.get_scan('real_plant')
    >>> _load_scan_measures(scan)
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    return _load_measures(_scan_measures_path(scan))


def _delete_file(file: 'File') -> None:
    """Delete the given file.

    Parameters
    ----------
    file : plantdb.commons.fsdb.core.File
        A file instance to delete.

    Raises
    ------
    IOError
        If the file path is outside the database.

    Notes
    -----
    We have to delete:
      - the JSON metadata file associated with the file.
      - the file

    See Also
    --------
    plantdb.commons.fsdb._file_path
    plantdb.commons.fsdb._is_safe_to_delete

    Examples
    --------
    >>> from plantdb.commons.test_database import test_database
    >>> from plantdb.commons.fsdb.file_ops import _delete_file
    >>> db = test_database('all', no_auth=True)
    >>> db.connect()
    >>> scan = db.get_scan('real_plant')
    >>> fs = scan.get_fileset('images')
    >>> file = fs.get_file('00000_rgb')
    >>> _delete_file(f)
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    if file.filename is None:
        # The filename attribute is defined when the file is written!
        logger.error(f"No 'filename' attribute defined for file id '{file.id}'.")
        logger.info("It means the file is not written on disk.")
        return

    file_path = _file_path(file)
    if not _is_safe_to_delete(file_path, file.db.path()):
        logger.error(f"File {file.filename} is not in the current database.")
        logger.debug(f"File path: '{file_path}'")
        raise IOError("Cannot delete files or directories outside of a local DB.")

    # - Delete the JSON metadata file associated with the `File` instance:
    file_md_path = _file_metadata_path(file)
    if file_md_path.is_file():
        try:
            file_md_path.unlink(missing_ok=False)
        except FileNotFoundError:
            logger.error(
                f"Could not delete the JSON metadata file for file '{file.id}' from '{file.fileset.scan.id}/{file.fileset.id}'.")
            logger.debug(f"JSON metadata file path: '{file_md_path}'.")
        else:
            logger.debug(
                f"Deleted JSON metadata file for file '{file.id}' from '{file.fileset.scan.id}/{file.fileset.id}'.")

    # - Delete the file associated with the `File` instance:
    if file_path.is_file():
        try:
            file_path.unlink(missing_ok=False)
        except FileNotFoundError:
            logger.error(f"Could not delete file '{file.id}' from '{file.fileset.scan.id}/{file.fileset.id}'.")
            logger.debug(f"File path: '{file_path}'.")
        else:
            logger.debug(f"Deleted file '{file.id}' from '{file.fileset.scan.id}/{file.fileset.id}'.")

    return


def _delete_fileset(fileset: 'Fileset') -> None:
    """Delete the given fileset.

    Parameters
    ----------
    fileset : plantdb.commons.fsdb.core.Fileset
        A fileset instance to delete.

    Raises
    ------
    IOError
        If the fileset path is outside the database.

    Notes
    -----
    We have to delete:
      - the files in the fileset
      - the fileset JSON metadata file
      - the fileset metadata directory
      - the fileset directory

    See Also
    --------
    plantdb.commons.fsdb._scan_path
    plantdb.commons.fsdb._fileset_path
    plantdb.commons.fsdb._is_safe_to_delete

    Examples
    --------
    >>> from plantdb.commons.test_database import test_database
    >>> from plantdb.commons.fsdb.file_ops import _delete_fileset
    >>> db = test_database('all', no_auth=True)
    >>> db.connect()
    >>> scan = db.get_scan('real_plant')
    >>> fs = scan.get_fileset('images')
    >>> _delete_fileset(fs)
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    fileset_path = _fileset_path(fileset)
    if not _is_safe_to_delete(fileset_path, fileset.db.path()):
        logger.error(f"Fileset {fileset.id} is not in the current database.")
        logger.debug(f"Fileset path: '{fileset_path}'.")
        raise IOError("Cannot delete files or directories outside of a local DB.")

    # - Delete the `Files` (and their metadata) belonging to the `Fileset` instance:
    files_list = fileset.list_files()
    for f_id in files_list:
        fileset.delete_file(f_id)

    # - Delete the JSON metadata file associated with the `Fileset` instance:
    json_md = _fileset_metadata_json_path(fileset)
    try:
        json_md.unlink(missing_ok=False)
    except FileNotFoundError:
        logger.warning(f"Could not find the JSON metadata file for fileset '{fileset.id}'.")
        logger.debug(f"JSON metadata file path: '{json_md}'.")
    else:
        logger.debug(f"Deleted the JSON metadata file for fileset '{fileset.id}'.")

    # - Delete the metadata directory associated with the `Fileset` instance:
    dir_md = _fileset_metadata_path(fileset)
    try:
        send2trash(dir_md)
    except:
        logger.warning(f"Could not find metadata directory for fileset '{fileset.id}'.")
        logger.debug(f"Metadata directory path: '{dir_md}'.")
    else:
        logger.debug(f"Deleted metadata directory for fileset '{fileset.id}'.")

    # - Delete the directory associated with the `Fileset` instance:
    try:
        send2trash(fileset_path)
    except:
        logger.warning(f"Could not find directory for fileset '{fileset.id}'.")
        logger.debug(f"Fileset directory path: '{fileset_path}'.")
    else:
        logger.debug(f"Deleted directory for fileset '{fileset.id}'.")
    return


def _delete_scan(scan: 'Scan') -> None:
    """Delete the given scan, starting by its `Fileset`s.

    Parameters
    ----------
    scan : plantdb.commons.fsdb.core.Scan
        A scan instance to delete.

    Raises
    ------
    IOError
        If the scan path is outside the database.

    See Also
    --------
    plantdb.commons.fsdb._scan_path
    plantdb.commons.fsdb._is_safe_to_delete

    Examples
    --------
    >>> from plantdb.commons.test_database import test_database
    >>> from plantdb.commons.fsdb.file_ops import _delete_scan
    >>> db = test_database('all', no_auth=True)
    >>> db.connect()
    >>> scan = db.get_scan('real_plant')
    >>> _delete_scan(scan)
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    scan_path = _scan_path(scan)
    if not _is_safe_to_delete(scan_path, scan.db.path()):
        raise IOError("Cannot delete files or directories outside of a local DB.")

    # - Delete the whole directory will get rid of everything (metadata, filesets, files):
    try:
        send2trash(scan_path)
    except:
        logger.warning(f"Could not find directory for scan '{scan.id}'.")
        logger.debug(f"Scan path: '{scan_path}'.")
    else:
        logger.debug(f"Deleted directory for scan '{scan.id}'.")

    return


def _delete_timelapse(db: 'FSDB', tl_id: str, recursive: bool = False) -> None:
    """Delete a timelapse container from the database.

    Parameters
    ----------
    db : plantdb.commons.fsdb.core.FSDB
        The filesystem database instance.
    tl_id : str
        Identifier of the timelapse to delete.
    recursive : bool
        If False and member scans exist, raises an error.
        If True, deletes the container and all member scans.

    Raises
    ------
    IOError
        If path is outside the DB.
    ValueError
        If non-empty and recursive=False.
    FileNotFoundError
        If the timelapse container directory does not exist.
    """
    tl_path = _timelapse_path(db, tl_id)
    if not _is_safe_to_delete(tl_path, db.path()):
        raise IOError("Cannot delete files or directories outside of a local DB.")
    if not tl_path.is_dir():
        raise FileNotFoundError(f"Timelapse '{tl_id}' not found at '{tl_path}'.")

    child_scans = [c for c in tl_path.iterdir() if c.is_dir() and not c.name.startswith('.')]
    if child_scans and not recursive:
        raise ValueError(f"Timelapse '{tl_id}' is not empty. Use recursive=True to delete it and its scans.")

    scan_paths = getattr(db, "_scan_paths", {})
    if hasattr(db, "scans") and isinstance(db.scans, dict):
        for child in child_scans:
            db.scans.pop(child.name, None)
            scan_paths.pop(child.name, None)

    send2trash(tl_path)
    logger.debug(f"Deleted timelapse container directory for '{tl_id}'.")


def _make_fileset(fileset: 'Fileset') -> Path:
    """Create the fileset directory.

    Parameters
    ----------
    fileset : plantdb.commons.fsdb.core.Fileset
        The fileset to use for directory creation.

    Returns
    -------
    pathlib.Path
        The created fileset directory.

    See Also
    --------
    plantdb.commons.fsdb._fileset_path

    Examples
    --------
    >>> from plantdb.commons.test_database import test_database
    >>> from plantdb.commons.fsdb.core import Scan
    >>> from plantdb.commons.fsdb.core import Fileset
    >>> from plantdb.commons.fsdb.file_ops import _make_fileset
    >>> from plantdb.commons.fsdb.file_ops import _make_scan
    >>> db = test_database('all', no_auth=True)
    >>> db.connect()
    >>> scan = Scan(db, 'new_scan')
    >>> _make_scan(scan)
    >>> fs = Fileset(scan, 'new_fs')
    >>> _make_fileset(fs)
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    path = _fileset_path(fileset)
    # Create the fileset directory if it does not exist:
    if not path.is_dir():
        path.mkdir(parents=True)
    return path


def _make_scan(scan: 'Scan') -> Path:
    """Create the scan directory.

    Parameters
    ----------
    scan : plantdb.commons.fsdb.core.Scan
        The scan to use for directory creation.

    Returns
    -------
    pathlib.Path
        The created scan directory.

    See Also
    --------
    plantdb.commons.fsdb._scan_path

    Examples
    --------
    >>> from plantdb.commons.test_database import test_database
    >>> from plantdb.commons.fsdb.core import Scan
    >>> from plantdb.commons.fsdb.file_ops import _make_scan
    >>> db = test_database('all', no_auth=True)
    >>> db.connect()
    >>> scan = Scan(db, 'new_scan')
    >>> _make_scan(scan)
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    path = _scan_path(scan)
    # Create the scan directory if it does not exist:
    if not path.is_dir():
        tl_id = None
        if hasattr(scan, "metadata") and isinstance(scan.metadata, dict):
            tl_meta = scan.metadata.get("timelapse")
            if isinstance(tl_meta, dict):
                tl_id = tl_meta.get("id")
        if tl_id:
            tl_path = _timelapse_path(scan.db, tl_id)
            if not tl_path.is_dir():
                tl_path.mkdir(parents=True, exist_ok=True)
            marker = _timelapse_marker(tl_path)
            if not marker.is_file():
                with marker.open("w") as f:
                    json.dump({"id": tl_id, "created_at": iso_date_now()}, f, indent=4)
        path.mkdir(parents=True)
    return path


def _store_scan(scan: 'Scan') -> None:
    """Dump the fileset and files structure associated with a `scan` on drive.

    Parameters
    ----------
    scan : plantdb.commons.fsdb.core.Scan
        A scan instance to save by dumping its underlying structure in its "files.json".

    See Also
    --------
    plantdb.commons.fsdb._scan_to_dict
    plantdb.commons.fsdb._scan_files_json

    Examples
    --------
    >>> from plantdb.commons.test_database import test_database
    >>> from plantdb.commons.fsdb.core import Scan
    >>> from plantdb.commons.fsdb.core import Fileset
    >>> from plantdb.commons.fsdb.file_ops import _store_scan
    >>> from plantdb.commons.fsdb.file_ops import _make_scan
    >>> db = test_database('all', no_auth=True)
    >>> db.connect()
    >>> scan = Scan(db, 'new_scan')
    >>> scan.set_metadata({'test': 'metadata'})
    >>> _make_scan(scan)
    >>> fs = Fileset(scan, 'new_fs')
    >>> _store_scan(scan)
    >>> db.reload(scan.id)
    >>> scan.id in db.scans
    >>> db.disconnect()  # clean up (delete) the temporary dummy database
    """
    structure = _scan_to_dict(scan)
    files_json = _scan_json_file(scan)
    with files_json.open(mode="w") as f:
        json.dump(structure, f, sort_keys=True, indent=4, separators=(',', ': '))
    logger.debug(f"The `files.json` file for scan '{scan.id}' has been updated!")
    return


def _is_scan_fileset_dir(dir_path: 'Path', extra_dirs: 'list[str]' = []) -> bool:
    """Whether a scan sub-directory is a fileset (i.e. is indexed by the manifest).

    Hidden directories and ``metadata`` (plus any ``extra_dirs``) are not filesets. This is the
    single source of truth for which scan sub-directories hold fileset data; both the manifest
    rebuild and the healthcheck ``is_recoverable_scan`` rely on it so the two cannot drift.

    Parameters
    ----------
    dir_path : pathlib.Path
        The path to the scan sub-directory to test.
    extra_dirs : list of str
        Additional sub-directory names that are not filesets (e.g. ``configs``).

    Returns
    -------
    bool
        ``True`` if the directory is a fileset directory.
    """
    return (
        dir_path.is_dir()
        and not dir_path.name.startswith('.')
        and dir_path.name not in {'metadata', *extra_dirs}
    )


def _rebuild_scan_files_json(scan_path: 'Path | str', extra_dirs: list[str] = []) -> Path:
    """Rebuild a scan's ``files.json`` manifest from its on-disk fileset directories.

    Used to recover a scan whose ``files.json`` is missing, empty or corrupt, while its
    fileset directories still hold the actual data. Each non-``metadata``/``extra``/hidden
    sub-directory of the scan is treated as a fileset, and each flat file inside it is
    registered as ``{"id": <stem>, "file": <name>}``.

    Parameters
    ----------
    scan_path : str or pathlib.Path
        The path to the scan directory whose ``files.json`` should be rebuilt.
    extra_dirs : list of str
        Sub-directory names that are not filesets (e.g. ``metadata``) and should be skipped.

    Returns
    -------
    pathlib.Path
        The path to the (re)written ``files.json``.

    Raises
    ------
    NotADirectoryError
        If ``scan_path`` is not a directory.

    See Also
    --------
    plantdb.commons.fsdb.file_ops._store_scan
    """
    import json

    scan_path = Path(scan_path)
    if not scan_path.is_dir():
        raise NotADirectoryError(f"Not a directory: '{scan_path}'")

    files_json = scan_path / "files.json"
    if files_json.is_file():
        # Keep a backup of the previous manifest before overwriting it.
        backup_file(files_json)

    filesets = []
    for fs_dir in scan_path.iterdir():
        if not _is_scan_fileset_dir(fs_dir, extra_dirs):
            continue
        files = []
        for f in fs_dir.iterdir():
            if f.is_file():
                files.append({"id": f.stem, "file": f.name})
        files.sort(key=lambda f: f["id"])
        filesets.append({"id": fs_dir.name, "files": files})
    filesets.sort(key=lambda fs: fs["id"])

    structure = {"filesets": filesets}
    with files_json.open(mode="w") as f:
        json.dump(structure, f, sort_keys=True, indent=4, separators=(',', ': '))
    logger.info(f"Rebuilt `files.json` for scan '{scan_path.name}' from {len(filesets)} fileset directories.")
    return files_json
