import importlib.util
import sys
from pathlib import Path
from unittest import TestCase
from unittest.mock import MagicMock, patch


def load_prepare_submission_module():
    script_path = (Path(__file__).resolve().parents[1]/ 'bin'/ 'prepare_submission.py')

    spec = importlib.util.spec_from_file_location('prepare_submission_script',script_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


prepare_submission = load_prepare_submission_module()


class TestPrepareSubmissionScript(TestCase):

    def test_email_submission_creates_eload_symlinks(self):
        submission = MagicMock()

        with (patch.object(sys,'argv',['prepare_submission.py', '--eload', '123']),
              patch.object( prepare_submission,'load_config'),
              patch.object(prepare_submission.log_cfg,'add_stdout_handler'),
              patch.object(prepare_submission.sub_cli_utils,'resolve_submission_ids',return_value=('submission-uuid', 123))
              as resolve_submission_ids,
              patch.object(prepare_submission,'SubmissionPreparation') as submission_preparation,
              patch.object(prepare_submission.sub_cli_utils,'move_eload_directories_and_create_symlinks') as move_directories):

            submission_preparation.return_value.__enter__.return_value = (submission)

            prepare_submission.main()

        resolve_submission_ids.assert_called_once_with(eload_id=123, create_if_missing=True)
        submission_preparation.assert_called_once_with('submission-uuid')
        move_directories.assert_called_once_with(123,'submission-uuid')

        submission.detect_all.assert_called_once_with(None,None)
        submission.link_submission_id_and_eload.assert_called_once_with('submission-uuid', 123,'email')

    def test_cli_submission_creates_eload_symlinks(self):
        converter = MagicMock()

        with (patch.object(sys,'argv',['prepare_submission.py','--submission_id','submission-uuid','--eload','123']),
              patch.object(prepare_submission,'load_config'),
              patch.object(prepare_submission.log_cfg,'add_stdout_handler'),
              patch.object(prepare_submission,'SubCLIToSubmissionConverter') as converter_class,
              patch.object(prepare_submission.sub_cli_utils,'move_eload_directories_and_create_symlinks') as move_directories):

            converter_class.return_value.__enter__.return_value = converter

            prepare_submission.main()

        converter_class.assert_called_once_with('submission-uuid')
        move_directories.assert_called_once_with(123, 'submission-uuid')

        converter.check_status.assert_called_once()
        converter.link_submission_id_and_eload.assert_called_once_with('submission-uuid',123,'eva-sub-cli')