#!/usr/bin/env python

# Copyright 2025 EMBL - European Bioinformatics Institute
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import logging
import sys
from argparse import ArgumentParser

from ebi_eva_common_pyutils.logger import logging_config as log_cfg

from eva_sub_cli_processing import sub_cli_utils
from eva_submission.submission_config import load_config
from eva_submission.submission_deletion import SubmissionDeletion

logger = log_cfg.get_logger(__name__)


def main():
    argparse = ArgumentParser(description='Delete/Archive submission')

    target = argparse.add_mutually_exclusive_group(required=True)
    target.add_argument('--submission_id', type=str, help='Submission ID of the submission')
    target.add_argument('--eload', type=int, help='The ELOAD number for the submission')

    argparse.add_argument('--ftp_box', required=False, type=int, choices=range(1, 21), default=None,
                          help='box number where the data has been uploaded')
    argparse.add_argument('--submitter', required=False, type=str, help='the name of the directory for the submitter')
    argparse.add_argument('-f', '--force_delete', action="store_true",
                          help='force delete the existing submission tar file in LTS directory')
    argparse.add_argument('--debug', action='store_true', default=False,
                          help='Set the script to output logging information at debug level.')

    args = argparse.parse_args()

    log_cfg.add_stdout_handler()
    if args.debug:
        log_cfg.set_log_level(logging.DEBUG)

    # Load the config_file from default location
    load_config()

    args.submission_id = sub_cli_utils.resolve_submission_id_and_move_eload_directories(args.submission_id, args.eload)
    if not args.submission_id:
        logger.error('Could not resolve the requested submission')
        sys.exit(1)

    # Do NOT use context manager to ensure the Submission object does not rewrite the config after deletion!
    submission_deletion = SubmissionDeletion(args.submission_id)
    submission_deletion.delete_submission(args.ftp_box, args.submitter, args.force_delete)


if __name__ == "__main__":
    main()
