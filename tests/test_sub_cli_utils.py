import os
import tempfile
from copy import deepcopy
from unittest import TestCase
from unittest.mock import patch, Mock

from ebi_eva_common_pyutils.config import cfg

from eva_sub_cli_processing import sub_cli_utils
from eva_sub_cli_processing.sub_cli_utils import get_tracking_details, update_tracking_details


class TestTrackingDetails(TestCase):

    def setUp(self):
        cfg.content = {'submissions': {'webservice': {'url': 'https://sub.ws', 'admin_username': 'admin',
                                                      'admin_password': 'pass'}}}

    def tearDown(self):
        cfg.content = {}

    def test_get_tracking_details(self):
        details = {'projectAccession': 'PRJEB1', 'analyses': [{'analysisAlias': 'a1'}]}
        response = Mock(text='{}', json=Mock(return_value=details))
        with patch.object(sub_cli_utils.requests, 'get', return_value=response) as m_get:
            assert get_tracking_details('sub1') == details
        assert m_get.call_args[0][0] == 'https://sub.ws/admin/submission/sub1/trackingDetails'

    def test_get_tracking_details_failure_returns_none(self):
        with patch.object(sub_cli_utils.requests, 'get', side_effect=ConnectionError('down')):
            assert get_tracking_details('sub1') is None

    def test_get_tracking_details_http_error_returns_none(self):
        response = Mock(text='')
        response.raise_for_status.side_effect = Exception('404')
        with patch.object(sub_cli_utils.requests, 'get', return_value=response):
            assert get_tracking_details('sub1') is None

    def test_update_tracking_details_sends_only_provided_fields(self):
        analyses = [{'analysisAlias': 'a1', 'aggregationType': 'basic'}]
        with patch.object(sub_cli_utils, 'put_to_sub_ws') as m_put:
            update_tracking_details('sub1', project_accession='PRJEB1', project_title='title',
                                    project_taxonomies='9606', analyses=analyses, metadata_json_file='/m.json')
        m_put.assert_called_once_with(
            'https://sub.ws/admin/submission/sub1/trackingDetails',
            {'projectAccession': 'PRJEB1', 'projectTitle': 'title', 'projectTaxonomies': '9606',
             'analyses': analyses, 'metadataJsonFile': '/m.json'}
        )

    def test_update_tracking_details_nothing_to_send(self):
        with patch.object(sub_cli_utils, 'put_to_sub_ws') as m_put:
            update_tracking_details('sub1')
        m_put.assert_not_called()

    def test_update_tracking_details_swallows_errors(self):
        with patch.object(sub_cli_utils, 'put_to_sub_ws', side_effect=Exception('boom')):
            update_tracking_details('sub1', project_accession='PRJEB1')  # must not raise

    def test_get_processing_state(self):
        response = Mock(text='x', status_code=200)
        response.json.return_value = {'step': 'BROKERING', 'status': 'RUNNING'}
        with patch.object(sub_cli_utils.requests, 'get', return_value=response):
            assert sub_cli_utils.get_processing_state('sub1') == ('BROKERING', 'RUNNING')

    def test_get_processing_state_not_found(self):
        response = Mock(text='not found', status_code=204)
        with patch.object(sub_cli_utils.requests, 'get', return_value=response):
            assert sub_cli_utils.get_processing_state('sub1') == (None, None)

    def test_get_processing_state_unavailable(self):
        with patch.object(sub_cli_utils.requests, 'get', side_effect=Exception('boom')):
            assert sub_cli_utils.get_processing_state('sub1') == (None, None)

    def test_get_processing_state_http_error(self):
        response = Mock(text='boom', status_code=500)
        response.raise_for_status.side_effect = Exception('500 Server Error')
        with patch.object(sub_cli_utils.requests, 'get', return_value=response):
            assert sub_cli_utils.get_processing_state('sub1') == (None, None)

    def test_delete_tracking_details(self):
        response = Mock(text='', status_code=200)
        with patch.object(sub_cli_utils.requests, 'delete', return_value=response) as m_delete:
            sub_cli_utils.delete_tracking_details('sub1')
        assert m_delete.call_args[0][0].endswith('/admin/submission/sub1/trackingDetails')
        response.raise_for_status.assert_called_once()

    def test_delete_tracking_details_not_found(self):
        response = Mock(text='not found', status_code=404)
        with patch.object(sub_cli_utils.requests, 'delete', return_value=response):
            assert sub_cli_utils.delete_tracking_details('sub1') is None
        response.raise_for_status.assert_not_called()

    def test_delete_tracking_details_does_not_raise(self):
        with patch.object(sub_cli_utils.requests, 'delete', side_effect=Exception('boom')):
            assert sub_cli_utils.delete_tracking_details('sub1') is None


class TestEloadDirectoryCompatibility(TestCase):

    def setUp(self):
        self.original_cfg = deepcopy(cfg.content)
        self.temp_dir = tempfile.TemporaryDirectory()

        self.submissions_dir = os.path.join(self.temp_dir.name, 'submissions')
        self.nobackup_submissions_dir = os.path.join(self.temp_dir.name, 'nobackup_submissions')

        os.makedirs(self.submissions_dir)
        os.makedirs(self.nobackup_submissions_dir)

        cfg.content = {'submissions_dir': self.submissions_dir,
                       'nobackup_submissions_dir': self.nobackup_submissions_dir}

        self.eload_id = 123
        self.eload_name = 'ELOAD_123'
        self.submission_id = 'submission-uuid'

    def tearDown(self):
        cfg.content = self.original_cfg
        self.temp_dir.cleanup()

    @property
    def parent_directories(self):
        return (self.submissions_dir, self.nobackup_submissions_dir)

    def create_submission_directories(self):
        for parent_dir in self.parent_directories:
            os.makedirs(os.path.join(parent_dir, self.submission_id))

    def test_create_eload_symlinks(self):
        self.create_submission_directories()

        sub_cli_utils.create_eload_symlinks(self.eload_id, self.submission_id)

        for parent_dir in self.parent_directories:
            eload_path = os.path.join(parent_dir, self.eload_name)
            submission_path = os.path.join(parent_dir, self.submission_id)

            self.assertTrue(os.path.islink(eload_path))
            self.assertEqual(os.readlink(eload_path), self.submission_id)
            self.assertEqual(os.path.realpath(eload_path), os.path.realpath(submission_path))

    def test_create_eload_symlinks_is_idempotent(self):
        self.create_submission_directories()

        sub_cli_utils.create_eload_symlinks(self.eload_id, self.submission_id)
        sub_cli_utils.create_eload_symlinks(self.eload_id, self.submission_id)

        for parent_dir in self.parent_directories:
            self.assertTrue(os.path.islink(os.path.join(parent_dir, self.eload_name)))

    def test_create_eload_symlinks_fails_when_target_missing(self):
        with self.assertRaises(FileNotFoundError):
            sub_cli_utils.create_eload_symlinks(self.eload_id, self.submission_id)

    def test_create_eload_symlinks_replaces_wrong_symlink(self):
        self.create_submission_directories()

        wrong_submission = os.path.join(self.submissions_dir, 'wrong-submission')
        os.makedirs(wrong_submission)

        eload_link = os.path.join(self.submissions_dir, self.eload_name)
        os.symlink('wrong-submission', eload_link, target_is_directory=True)

        sub_cli_utils.create_eload_symlinks(self.eload_id, self.submission_id)

        self.assertEqual(os.readlink(eload_link), self.submission_id)

    def test_create_eload_symlinks_rejects_real_eload_directory(self):
        self.create_submission_directories()

        os.makedirs(os.path.join(self.submissions_dir, self.eload_name))

        with self.assertRaises(FileExistsError):
            sub_cli_utils.create_eload_symlinks(self.eload_id, self.submission_id)

    def test_move_legacy_directories_and_create_symlinks(self):
        for parent_dir in self.parent_directories:
            eload_dir = os.path.join(parent_dir, self.eload_name)
            os.makedirs(eload_dir)

            with open(os.path.join(eload_dir, 'test-data.txt'), 'w') as output:
                output.write('legacy data')

        legacy_config = os.path.join(self.submissions_dir, self.eload_name, f'.{self.eload_name}_config.yml')
        with open(legacy_config, 'w') as output:
            output.write('version: 1.24.0')

        sub_cli_utils.move_eload_directories_and_create_symlinks(self.eload_id, self.submission_id)

        for parent_dir in self.parent_directories:
            eload_path = os.path.join(parent_dir, self.eload_name)
            submission_path = os.path.join(parent_dir, self.submission_id)

            self.assertTrue(os.path.isdir(submission_path))
            self.assertTrue(os.path.islink(eload_path))
            self.assertEqual(os.readlink(eload_path), self.submission_id)
            self.assertTrue(os.path.isfile(os.path.join(submission_path, 'test-data.txt')))

        renamed_config = os.path.join(self.submissions_dir, self.submission_id, f'.{self.submission_id}_config.yml')

        self.assertTrue(os.path.isfile(renamed_config))
        self.assertFalse(os.path.exists(legacy_config))

    def test_move_creates_symlinks_when_eload_directories_absent(self):
        self.create_submission_directories()

        sub_cli_utils.move_eload_directories_and_create_symlinks(self.eload_id, self.submission_id)

        for parent_dir in self.parent_directories:
            self.assertTrue(os.path.islink(os.path.join(parent_dir, self.eload_name)))

    def test_move_rejects_existing_destination(self):
        os.makedirs(os.path.join(
            self.submissions_dir, self.eload_name))
        os.makedirs(os.path.join(self.submissions_dir, self.submission_id))

        with self.assertRaises(FileExistsError):
            sub_cli_utils.move_eload_directories_and_create_symlinks(self.eload_id, self.submission_id)

    def test_move_rejects_non_directory_eload_path(self):
        eload_path = os.path.join(self.submissions_dir, self.eload_name)

        with open(eload_path, 'w') as output:
            output.write('not a directory')

        with self.assertRaises(ValueError):
            sub_cli_utils.move_eload_directories_and_create_symlinks(self.eload_id, self.submission_id)

    def test_resolve_submission_id_from_eload(self):
        with (patch.object(sub_cli_utils,'fetch_submission_from_eload',
                           return_value={'submissionId': self.submission_id}) as fetch_submission,
            patch.object(sub_cli_utils, 'get_or_generate_submission_id_for_eload') as generate_id,
            patch.object(sub_cli_utils, 'move_eload_directories_and_create_symlinks') as move_directories):
            result = sub_cli_utils.resolve_submission_id_and_move_eload_directories(eload_id=self.eload_id)

        self.assertEqual(result, self.submission_id)
        fetch_submission.assert_called_once_with(self.eload_id)
        generate_id.assert_not_called()
        move_directories.assert_called_once_with(self.eload_id, self.submission_id)

    def test_resolve_submission_id_from_submission_id(self):
        with (patch.object(sub_cli_utils, 'fetch_submission',
                           return_value={'submissionId': self.submission_id,
                                         'eloadId': self.eload_id}) as fetch_submission,
              patch.object(sub_cli_utils, 'move_eload_directories_and_create_symlinks') as move_directories):
            result = sub_cli_utils.resolve_submission_id_and_move_eload_directories(submission_id=self.submission_id)

        self.assertEqual(result, self.submission_id)
        fetch_submission.assert_called_once_with(self.submission_id)
        move_directories.assert_called_once_with(self.eload_id, self.submission_id)

    def test_resolve_submission_without_eload_does_not_migrate(self):
        with (patch.object(sub_cli_utils, 'fetch_submission',
                           return_value={'submissionId': self.submission_id, 'eloadId': None}),
              patch.object(sub_cli_utils, 'move_eload_directories_and_create_symlinks') as move_directories):
            result = sub_cli_utils.resolve_submission_id_and_move_eload_directories(submission_id=self.submission_id)

        self.assertEqual(result, self.submission_id)
        move_directories.assert_not_called()

    def test_resolve_submission_returns_none_when_not_found(self):
        with (patch.object(sub_cli_utils, 'fetch_submission', return_value=None),
              patch.object(sub_cli_utils, 'move_eload_directories_and_create_symlinks') as move_directories):
            result = sub_cli_utils.resolve_submission_id_and_move_eload_directories(submission_id=self.submission_id)

        self.assertIsNone(result)
        move_directories.assert_not_called()

    def test_resolve_submission_requires_exactly_one_identifier(self):
        with self.assertRaises(ValueError):
            sub_cli_utils.resolve_submission_id_and_move_eload_directories()

        with self.assertRaises(ValueError):
            sub_cli_utils.resolve_submission_id_and_move_eload_directories(submission_id=self.submission_id, eload_id=self.eload_id)
