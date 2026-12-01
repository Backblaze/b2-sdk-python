######################################################################
#
# File: test/unit/sync/test_regression_sync_actions.py
#
# Copyright 2026 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################
"""Regression tests for sync actions and downloads to local files.

Tests marked with ``@known_defect`` describe a defect that is still present: they assert the correct
behaviour and are strict expected failures, so the default run stays green and fails with
"XPASS(strict)" once the defect is fixed (then remove the decorator). To see them fail, run
``pytest --runxfail -m known_defect`` (see ``test/known_defect.py``). The ``C<n>`` identifiers are
short labels that also appear in the test names and decorators.
"""

from __future__ import annotations

import os
import platform
import stat
from functools import partial
from unittest import mock

import pytest
from apiver_deps import (
    B2Api,
    B2HttpApiConfig,
    InMemoryAccountInfo,
    InMemoryCache,
    RawSimulator,
    ServerDefaultSyncEncryptionSettingsProvider,
)
from apiver_deps_exception import ChecksumMismatch, TruncatedOutput

from b2sdk._internal.scan.path import B2Path
from b2sdk._internal.sync.action import B2CopyAction, B2DownloadAction
from test.known_defect import expect
from test.unit.b2_simulator import raw_api_class

pytestmark = [pytest.mark.apiver(from_ver=2)]

REMOTE_MTIME_MILLIS = 1_000_000_000_000  # 2001-09-09


@pytest.fixture
def api_and_bucket():
    api = B2Api(
        InMemoryAccountInfo(),
        cache=InMemoryCache(),
        api_config=B2HttpApiConfig(_raw_api_class=raw_api_class(RawSimulator)),
    )
    account_id, key = api.session.raw_api.create_account()
    api.authorize_account(application_key_id=account_id, application_key=key, realm='production')
    return api, api.create_bucket('sync-bucket', 'allPublic')


def _download_action(bucket, file_version, local_path):
    path = B2Path(file_version.file_name, file_version, [file_version])
    return B2DownloadAction(
        path,
        file_version.file_name,
        str(local_path),
        ServerDefaultSyncEncryptionSettingsProvider(),
    )


def _corrupt_stored_sha1(api, bucket, file_version):
    sim_bucket = api.session.raw_api.bucket_id_to_bucket[bucket.id_]
    sim_bucket.file_id_to_file[file_version.id_].content_sha1 = 'f' * 40


class TestDownloadedFileModTime:
    def test_c3_failed_checksum_does_not_stamp_remote_mtime(self, api_and_bucket, tmp_path):
        """C3: a download that fails validation must not leave a file that looks current."""
        api, bucket = api_and_bucket
        fv = bucket.upload_bytes(
            b'hello world',
            'f.txt',
            file_info={'src_last_modified_millis': str(REMOTE_MTIME_MILLIS)},
        )
        _corrupt_stored_sha1(api, bucket, fv)
        target = tmp_path / 'out.txt'
        with pytest.raises((ChecksumMismatch, TruncatedOutput)):
            bucket.download_file_by_id(fv.id_).save_to(target)
        # either the file is gone, or it does not carry the remote mod time
        if target.exists():
            assert (
                int(target.stat().st_mtime * 1000) != REMOTE_MTIME_MILLIS
            ), 'the remote modification time was set on a file that failed validation'


class TestSyncDownloadAction:
    def test_c3_failed_download_leaves_no_temp_file(self, api_and_bucket, tmp_path):
        """C3: after a failed sync download the .b2.sync.tmp file must not be left behind."""
        api, bucket = api_and_bucket
        fv = bucket.upload_bytes(b'hello world', 'f.txt')
        _corrupt_stored_sha1(api, bucket, fv)
        action = _download_action(bucket, fv, tmp_path / 'f.txt')
        with pytest.raises((ChecksumMismatch, TruncatedOutput)):
            action.do_action(bucket, None)
        assert not (tmp_path / 'f.txt').exists(), 'final file was created'
        expect(not (tmp_path / 'f.txt.b2.sync.tmp').exists(), 'temporary file left behind')

    def test_c3_cleanup_failure_preserves_download_error(self, api_and_bucket, tmp_path, caplog):
        api, bucket = api_and_bucket
        fv = bucket.upload_bytes(b'hello world', 'f.txt')
        _corrupt_stored_sha1(api, bucket, fv)
        action = _download_action(bucket, fv, tmp_path / 'f.txt')
        with mock.patch('os.unlink', side_effect=PermissionError('cleanup failed')):
            with pytest.raises((ChecksumMismatch, TruncatedOutput)):
                action.do_action(bucket, None)
        assert 'Could not remove temporary sync download' in caplog.text

    def test_c17_failed_replacement_keeps_previous_local_copy(self, api_and_bucket, tmp_path):
        """C17: if moving the new file into place fails, the old local file must still exist.

        The fault is injected into both os.rename and os.replace, so the test does not depend on
        which of them the implementation uses to move the file into place.
        """
        api, bucket = api_and_bucket
        fv = bucket.upload_bytes(b'new content', 'f.txt')
        local = tmp_path / 'f.txt'
        local.write_bytes(b'old content')
        action = _download_action(bucket, fv, local)
        injected = []

        def fail(*args, **kwargs):
            injected.append(args)
            raise OSError('simulated replacement failure')

        with mock.patch('os.rename', side_effect=fail), mock.patch('os.replace', side_effect=fail):
            with pytest.raises(OSError, match='simulated replacement failure'):
                action.do_action(bucket, None)
        assert injected, 'the download never tried to move the new file into place'
        expect(local.exists(), 'the previous local copy was removed')
        expect(local.read_bytes() == b'old content', 'the previous local copy was changed')
        assert not (tmp_path / 'f.txt.b2.sync.tmp').exists()

    def test_c17_guard_successful_download_replaces_file(self, api_and_bucket, tmp_path):
        """Guard for C17: a normal sync download replaces the local file and leaves no temp file."""
        api, bucket = api_and_bucket
        fv = bucket.upload_bytes(b'new content', 'f.txt')
        local = tmp_path / 'f.txt'
        local.write_bytes(b'old content')
        _download_action(bucket, fv, local).do_action(bucket, None)
        assert local.read_bytes() == b'new content', 'the download did not replace the file'
        assert not os.path.exists(str(local) + '.b2.sync.tmp'), 'temporary file left behind'


class TestSyncMessages:
    NAME = 'dir/evil\x1b[31mname'

    def _path(self):
        return B2Path(self.NAME, mock.Mock(), [])

    def test_c24_download_message_escapes_control_characters(self):
        """C24: remote names with control chars must be escaped in output."""
        action = B2DownloadAction(self._path(), self.NAME, 'out/x', mock.Mock())
        reporter = mock.Mock()
        action.do_report(mock.Mock(), reporter)
        printed = reporter.print_completion.call_args[0][0]
        assert printed == r"dnload 'dir/evil\x1b[31mname'"

    def test_c24_copy_message_escapes_control_characters(self):
        """C24: same for copy actions."""
        action = B2CopyAction(
            self.NAME, self._path(), 'dest', mock.Mock(), mock.Mock(), mock.Mock()
        )
        reporter = mock.Mock()
        action.do_report(mock.Mock(), reporter)
        printed = reporter.print_completion.call_args[0][0]
        assert printed == r"copy 'dir/evil\x1b[31mname'"


class TestSyncDestinationContainment:
    def test_download_preserves_source_mtime(self, api_and_bucket, tmp_path):
        _, bucket = api_and_bucket
        version = bucket.upload_bytes(
            b'content', 'a', file_info={'src_last_modified_millis': str(REMOTE_MTIME_MILLIS)}
        )
        target = tmp_path / 'a'
        _download_action(bucket, version, target).do_action(bucket, None)
        assert target.read_bytes() == b'content'
        assert round(target.stat().st_mtime * 1000) == REMOTE_MTIME_MILLIS

    @staticmethod
    def _swap_parent(subdir, outside):
        subdir.rename(subdir.with_name('original-subdir'))
        subdir.symlink_to(outside, target_is_directory=True)

    def _save_and_swap(self, save, subdir, outside, file):
        save(file)
        self._swap_parent(subdir, outside)

    @pytest.mark.skipif(platform.system() == 'Windows', reason='requires symlink support')
    @pytest.mark.parametrize('swap_at', ['before_worker', 'before_open', 'after_save'])
    @pytest.mark.parametrize('remote_name', ['subdir/a', 'subdir/new/a'])
    def test_worker_rechecks_swapped_parent(self, api_and_bucket, tmp_path, swap_at, remote_name):
        from b2sdk.v3 import B2Folder, LocalFolder, Synchronizer
        from b2sdk.v3.exception import UnsupportedFilename

        _, bucket = api_and_bucket
        bucket.upload_bytes(b'replacement', remote_name)
        root = tmp_path / 'root'
        subdir = root / 'subdir'
        subdir.mkdir(parents=True)
        outside = tmp_path / 'outside'
        outside.mkdir()
        protected = outside / 'a'
        protected.write_bytes(b'original outside content')
        actions = list(
            Synchronizer(max_workers=1)._make_folder_sync_actions(
                B2Folder(bucket.name, '', bucket.api),
                LocalFolder(str(root)),
                now_millis=2_000_000_000_000,
                reporter=mock.MagicMock(),
            )
        )
        assert len(actions) == 1
        action = actions[0]
        with mock.patch.object(
            action, '_ensure_directory_existence', wraps=action._ensure_directory_existence
        ) as ensure:
            if swap_at == 'before_worker':
                self._swap_parent(subdir, outside)
            elif swap_at == 'before_open':
                ensure.side_effect = partial(self._swap_parent, subdir, outside)
            if swap_at == 'after_save':
                downloaded = bucket.download_file_by_id(action.source_path.selected_version.id_)
                with mock.patch.object(
                    bucket, 'download_file_by_id', return_value=downloaded
                ), mock.patch.object(
                    downloaded,
                    'save',
                    side_effect=partial(self._save_and_swap, downloaded.save, subdir, outside),
                ):
                    with pytest.raises(UnsupportedFilename):
                        action.do_action(bucket, None)
            else:
                with pytest.raises(UnsupportedFilename):
                    action.do_action(bucket, None)
        assert protected.read_bytes() == b'original outside content'
        assert not (outside / 'a.b2.sync.tmp').exists()
        assert {path.name for path in outside.iterdir()} == {'a'}
        # Only descriptor-pinned cleanup can reach the renamed directory; pathname cleanup refuses.
        if (
            swap_at == 'after_save'
            and os.open in os.supports_dir_fd
            and os.unlink in os.supports_dir_fd
        ):
            assert not list((root / 'original-subdir').rglob('*.b2.sync.tmp'))

    @pytest.mark.skipif(platform.system() == 'Windows', reason='requires POSIX permissions')
    @pytest.mark.parametrize('pinned_directory', [True, False])
    def test_download_file_mode_follows_umask(self, api_and_bucket, tmp_path, pinned_directory):
        # A custom opener passed to open() defaults to mode 0o777, which would make every
        # downloaded file executable; the file must get 0o666 filtered by the umask instead.
        _, bucket = api_and_bucket
        version = bucket.upload_bytes(b'content', 'a')
        target = tmp_path / 'a'
        action = _download_action(bucket, version, target)
        previous_umask = os.umask(0o022)
        try:
            if pinned_directory:
                action.do_action(bucket, None)
            else:
                with mock.patch.object(
                    B2DownloadAction, '_open_destination_directory', return_value=None
                ):
                    action.do_action(bucket, None)
        finally:
            os.umask(previous_umask)
        assert target.read_bytes() == b'content'
        assert stat.S_IMODE(target.stat().st_mode) == 0o644

    @pytest.mark.skipif(platform.system() == 'Windows', reason='requires POSIX permissions')
    @pytest.mark.skipif(
        hasattr(os, 'geteuid') and os.geteuid() == 0, reason='root ignores directory permissions'
    )
    def test_download_into_unreadable_directory_succeeds(self, api_and_bucket, tmp_path):
        # The scanner tolerates a write-only directory (chmod 0300), so the download must too.
        _, bucket = api_and_bucket
        version = bucket.upload_bytes(b'content', 'drop/a')
        drop = tmp_path / 'root' / 'drop'
        drop.mkdir(parents=True)
        drop.chmod(0o300)
        try:
            _download_action(bucket, version, drop / 'a').do_action(bucket, None)
        finally:
            drop.chmod(0o700)
        assert (drop / 'a').read_bytes() == b'content'
        assert not (drop / 'a.b2.sync.tmp').exists()

    @pytest.mark.skipif(platform.system() == 'Windows', reason='requires symlink support')
    def test_parent_swapped_after_mtime_is_refused_before_replace(self, api_and_bucket, tmp_path):
        from b2sdk._internal.sync import action as action_module
        from b2sdk.v3 import LocalFolder
        from b2sdk.v3.exception import UnsupportedFilename

        _, bucket = api_and_bucket
        version = bucket.upload_bytes(b'replacement', 'subdir/a')
        root = tmp_path / 'root'
        subdir = root / 'subdir'
        subdir.mkdir(parents=True)
        outside = tmp_path / 'outside'
        outside.mkdir()
        real_set_file_mtime = action_module.set_file_mtime

        def set_mtime_then_swap(path, millis):
            real_set_file_mtime(path, millis)
            self._swap_parent(subdir, outside)

        action = B2DownloadAction(
            B2Path(version.file_name, version, [version]),
            version.file_name,
            str(subdir / 'a'),
            ServerDefaultSyncEncryptionSettingsProvider(),
            destination_folder=LocalFolder(str(root)),
        )
        with mock.patch.object(action_module, 'set_file_mtime', set_mtime_then_swap):
            with pytest.raises(UnsupportedFilename):
                action.do_action(bucket, None)
        assert list(outside.iterdir()) == []

    @pytest.mark.skipif(platform.system() == 'Windows', reason='requires symlink support')
    def test_policy_rejects_final_path_escaping_through_symlink(self, tmp_path):
        # Isolates the policy guard: the temporary path stays inside the root, the final one escapes.
        from b2sdk._internal.sync.policy import DownPolicy
        from b2sdk.v3 import LocalFolder
        from b2sdk.v3.exception import UnsupportedFilename

        root = tmp_path / 'root'
        root.mkdir()
        outside_file = tmp_path / 'outside'
        outside_file.write_bytes(b'original outside content')
        (root / 'a').symlink_to(outside_file)
        policy = DownPolicy.__new__(DownPolicy)
        policy._dest_folder = LocalFolder(str(root))
        policy._source_folder = mock.MagicMock()
        policy._source_path = mock.MagicMock(relative_path='a')
        policy._encryption_settings_provider = ServerDefaultSyncEncryptionSettingsProvider()
        with pytest.raises(UnsupportedFilename):
            policy._make_transfer_action()
        assert outside_file.read_bytes() == b'original outside content'

    @pytest.mark.skipif(platform.system() == 'Windows', reason='requires symlink support')
    def test_download_action_refuses_existing_temporary_symlink(self, api_and_bucket, tmp_path):
        _, bucket = api_and_bucket
        version = bucket.upload_bytes(b'replacement', 'a')
        protected = tmp_path / 'outside'
        protected.write_bytes(b'original outside content')
        root = tmp_path / 'root'
        root.mkdir()
        temporary = root / 'a.b2.sync.tmp'
        temporary.symlink_to(protected)
        with pytest.raises(FileExistsError):
            _download_action(bucket, version, root / 'a').do_action(bucket, None)
        assert protected.read_bytes() == b'original outside content'
        assert temporary.is_symlink()
        assert not (root / 'a').exists()

    @pytest.mark.skipif(platform.system() == 'Windows', reason='requires symlink support')
    @pytest.mark.parametrize('operation', ['write', 'delete', 'temporary_write', 'final_write'])
    def test_outside_destination_is_refused(self, api_and_bucket, tmp_path, operation):
        from b2sdk.v3 import (
            B2Folder,
            KeepOrDeleteMode,
            LocalFolder,
            NewerFileSyncMode,
            Synchronizer,
        )
        from b2sdk.v3.exception import UnsupportedFilename

        _, bucket = api_and_bucket
        root = tmp_path / 'root'
        root.mkdir()
        outside = tmp_path / 'outside'
        outside.mkdir()
        protected = outside / 'a'
        protected.write_bytes(b'original outside content')
        if operation == 'final_write':
            (root / 'a').symlink_to(protected)
            remote_name = 'a'
        elif operation == 'temporary_write':
            (root / 'a.b2.sync.tmp').symlink_to(protected)
            remote_name = 'a'
        else:
            (root / 'link').symlink_to(outside, target_is_directory=True)
            remote_name = 'link/a'
        if operation != 'delete':
            bucket.upload_bytes(b'replacement', remote_name)
        synchronizer = Synchronizer(
            max_workers=1,
            allow_empty_source=True,
            newer_file_mode=NewerFileSyncMode.REPLACE,
            keep_days_or_delete=(
                KeepOrDeleteMode.DELETE if operation == 'delete' else KeepOrDeleteMode.NO_DELETE
            ),
        )
        with pytest.raises(UnsupportedFilename):
            synchronizer.sync_folders(
                B2Folder(bucket.name, '', bucket.api),
                LocalFolder(str(root)),
                now_millis=2_000_000_000_000,
                reporter=mock.MagicMock(),
            )
        assert protected.read_bytes() == b'original outside content'
