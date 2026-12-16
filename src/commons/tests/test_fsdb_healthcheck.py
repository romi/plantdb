"""End-to-end tests for the `fsdb_healthcheck` CLI's fix helpers.

Uses the real ``real_plant_analyzed`` dataset as ground truth: each test works on a fresh
directory copy so it never mutates the shared cached database and the mutations done in one
test never leak into the next.
"""

import json
import logging
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from click.testing import CliRunner

from plantdb.commons.cli import fsdb_healthcheck
from plantdb.commons.fsdb.core import FSDB
from plantdb.commons.fsdb.validation import _is_scan_dataset
from plantdb.commons.test_database import test_database


def expected_manifest(scan_path: Path):
    """Ground truth: build the fileset/file map from what is actually on disk.

    The scan's own ``files.json`` can be stale (e.g. the shared Colmap fileset lists 6
    files while 8 exist), so the dependable reference is the fileset directories
    themselves. Each non-``metadata`` directory is a fileset whose files are its entries.
    """
    result = {}
    for d in sorted(p for p in scan_path.iterdir() if p.is_dir()
                    and p.name != 'metadata' and not p.name.startswith('.')):
        result[d.name] = frozenset((f.stem, f.name) for f in d.iterdir() if f.is_file())
    return result


class TestFsdbHealthcheckFixes(unittest.TestCase):
    """Intentional corruption scenarios, verified against ground truth."""

    def setUp(self):
        self._tmpdir = Path(tempfile.mkdtemp(prefix='fsdb_healthcheck_test_'))
        # Fresh copy per test: never touch the shared cached database.
        self.db_path = self._tmpdir / 'db'
        shutil.copytree(test_database('real_plant_analyzed').path(), self.db_path)
        self.db = FSDB(self.db_path, no_auth=True)
        self.scan_path = self.db.path() / 'real_plant_analyzed'
        self.ground_truth = expected_manifest(self.scan_path)
        self.logger = logging.getLogger('test_fsdb_healthcheck')

    def tearDown(self):
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    # --- helper -------------------------------------------------------------

    def _corrupt_manifest(self, kind):
        p = self.scan_path / 'files.json'
        if kind == 'missing':
            p.unlink()
        elif kind == 'empty':
            p.write_text('')
        elif kind == 'notjson':
            p.write_text('{ not json')
        elif kind == 'nofilesets':
            p.write_text(json.dumps({'foo': []}))
        else:
            raise ValueError(kind)

    def _assert_recoverable_manifest_fixed(self, kind):
        """Corrupt the manifest, then check `fix_bad_scan_manifests` restores ground truth."""
        self._corrupt_manifest(kind)
        self.assertFalse(_is_scan_dataset(self.scan_path),
                         f'{kind}: a corrupt manifest must fail validation')
        self.assertTrue(fsdb_healthcheck.is_recoverable_scan(self.scan_path),
                        f'{kind}: intact data must be recoverable')
        fsdb_healthcheck.fix_bad_scan_manifests(self.db, [self.scan_path], self.logger)
        self.assertEqual(expected_manifest(self.scan_path), self.ground_truth,
                         f'{kind}: rebuild must restore every fileset & file on disk')
        self.assertTrue(_is_scan_dataset(self.scan_path),
                        f'{kind}: scan must validate after the rebuild')
        if kind != 'missing':
            # A backup of the previous manifest is kept only when one existed.
            self.assertTrue(list(self.scan_path.glob('files_*.json')),
                            f'{kind}: the previous manifest should be backed up')

    # --- A: each recoverable manifest corruption is rebuilt to ground truth ---

    def test_recoverable_missing_manifest(self):
        self._assert_recoverable_manifest_fixed('missing')

    def test_recoverable_empty_manifest(self):
        self._assert_recoverable_manifest_fixed('empty')

    def test_recoverable_corrupt_json_manifest(self):
        self._assert_recoverable_manifest_fixed('notjson')

    def test_recoverable_missing_filesets_key(self):
        self._assert_recoverable_manifest_fixed('nofilesets')

    # --- B: no data, nothing to save -> not recoverable --------------------

    def test_empty_fileset_not_recoverable(self):
        # A scan whose only "fileset" is empty holds no data to salvage.
        empty = self.db_path / 'empty_scan'
        (empty / 'metadata').mkdir(parents=True)
        (empty / 'fileset_01').mkdir()
        self.assertFalse(fsdb_healthcheck.is_recoverable_scan(empty))

    def test_metadata_only_not_recoverable(self):
        scan = self.scan_path
        for d in [p for p in scan.iterdir() if p.is_dir() and p.name != 'metadata']:
            shutil.rmtree(d)
        (scan / 'files.json').write_text(json.dumps({'filesets': []}))
        self.assertFalse(fsdb_healthcheck.is_recoverable_scan(scan))

    # --- C: --fix-missing prunes a reference to a deleted file --------------

    def test_fix_missing_prunes_deleted_file(self):
        image = self.scan_path / 'images' / '00001_rgb.jpg'
        self.assertTrue(image.is_file())
        image.unlink()
        fsdb_healthcheck.fix_missing_scans_reference(self.db, [self.scan_path], self.logger)
        # Read the pruned manifest directly; disk now lacks the image.
        data = json.loads((self.scan_path / 'files.json').read_text())
        man = {fs['id']: frozenset((f['id'], f['file']) for f in fs['files']) for fs in data['filesets']}
        self.assertNotIn(('00001_rgb', '00001_rgb.jpg'), man['images'],
                         'the deleted file must be pruned from files.json')
        self.assertEqual(len(man['images']), len(self.ground_truth['images']) - 1,
                         'only the deleted image should be pruned')

    # --- D: a non-recoverable scan is sent to trash -------------------------

    def test_non_recoverable_scan_is_trashed(self):
        broken = self.db.path() / 'broken_scan'
        shutil.copytree(self.scan_path, broken, ignore=shutil.ignore_patterns('metadata'))
        # Missing metadata => not valid, and not recoverable either.
        self.assertFalse(_is_scan_dataset(broken))
        self.assertFalse(fsdb_healthcheck.is_recoverable_scan(broken))

        sent = []
        with mock.patch.object(fsdb_healthcheck, 'yes_no_abort_choice', return_value=True), \
                mock.patch.object(fsdb_healthcheck, 'send2trash', side_effect=lambda p: sent.append(str(p))):
            fsdb_healthcheck.fix_missing_scans_reference(self.db, [broken], self.logger)
        self.assertIn(str(broken), sent, 'the broken scan must be moved to trash')

    # --- E: CLI wiring -------------------------------------------------------

    def test_main_fix_runs_single_pass_and_restores(self):
        (self.scan_path / 'files.json').unlink()
        runner = CliRunner()
        with mock.patch.object(fsdb_healthcheck, '_scan_paths', wraps=fsdb_healthcheck._scan_paths) as sp:
            res = runner.invoke(fsdb_healthcheck.main, [str(self.db.path()), '--fix'])
        self.assertEqual(res.exit_code, 0, res.output)
        self.assertEqual(expected_manifest(self.scan_path), self.ground_truth)
        self.assertEqual(sp.call_count, 1, '--fix must walk the DB once, not twice')

    def test_main_fix_manifest_alone_rebuilds(self):
        (self.scan_path / 'files.json').write_text('')
        runner = CliRunner()
        res = runner.invoke(fsdb_healthcheck.main, [str(self.db.path()), '--fix-manifest'])
        self.assertEqual(res.exit_code, 0, res.output)
        self.assertEqual(expected_manifest(self.scan_path), self.ground_truth)


if __name__ == '__main__':
    unittest.main()
