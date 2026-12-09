#!/usr/bin/env python

# Copyright 2020 EMBL - European Bioinformatics Institute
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
from eva_submission.submission_validation import SubmissionValidation

logger = log_cfg.get_logger(__name__)


def main():
    argparse = ArgumentParser(description='Validate a Submission by checking the data and metadata format and semantics.')

    target = argparse.add_mutually_exclusive_group(required=True)
    target.add_argument('--submission_id', type=str, help='Submission ID of the submission')
    target.add_argument('--eload', type=int, help='The ELOAD number for the submission')

    argparse.add_argument('--validation_tasks', required=False, type=str, nargs='+',
                          default=SubmissionValidation.all_validation_tasks, choices=SubmissionValidation.all_validation_tasks,
                          help='task or set of tasks to perform during validation')
    group = argparse.add_argument_group('report or set-as-valid',
                                        'Either generate report or set validation result as valid')
    group = group.add_mutually_exclusive_group(required=False)
    group.add_argument('--set_as_valid', action='store_true', default=False,
                       help='Set the script to consider the validation tasks performed as valid in the final '
                            'evaluation. This does not affect the actual report but only change the final '
                            'evaluation')
    group.add_argument('--report', action='store_true', default=False,
                       help='Set the script to only report the results based on previously run validation.')
    argparse.add_argument('--shallow_validation', action='store_true', default=False,
                          help='Set the validation to be performed on the first 10000 records of the VCF. '
                               'Only applies if the number of records exceed 10000')
    argparse.add_argument('--nextflow_config', type=str, required=False,
                          help='Path to the configuration file that will be applied to the Nextflow process. '
                               'This will override other nextflow configuration files on the filesystem')
    argparse.add_argument('--debug', action='store_true', default=False,
                          help='Set the script to output logging information at debug level')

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

    with SubmissionValidation(args.submission_id, nextflow_config=args.nextflow_config) as submission_validation:
        submission_validation.upgrade_to_new_version_if_needed()
        if not args.report:
            try:
                if args.set_as_valid:
                    submission_validation.set_validation_task_result_valid(args.validation_tasks)
                else:
                    submission_validation.validate(args.validation_tasks, args.shallow_validation)
            except Exception as e:
                submission_validation.update_submission_status(sub_cli_utils.VALIDATION, sub_cli_utils.FAILURE)
                raise e
        submission_validation.report()


if __name__ == "__main__":
    main()
