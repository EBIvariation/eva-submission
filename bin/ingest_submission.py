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
from copy import copy

from ebi_eva_common_pyutils.logger import logging_config as log_cfg

from eva_sub_cli_processing import sub_cli_utils
from eva_submission.submission_config import load_config
from eva_submission.submission_ingestion import SubmissionIngestion

logger = log_cfg.get_logger(__name__)


def main():
    default_tasks = copy(SubmissionIngestion.all_tasks)
    default_tasks.remove('archive_only')
    argparse = ArgumentParser(description='Accession and ingest submission data into EVA')

    target = argparse.add_mutually_exclusive_group(required=True)
    target.add_argument('--submission_id', type=str, help='Submission ID of the submission')
    target.add_argument('--eload', type=int, help='The ELOAD number for the submission')

    argparse.add_argument('--tasks', required=False, type=str, nargs='+',
                          default=default_tasks, choices=SubmissionIngestion.all_tasks,
                          help='Task or set of tasks to perform during ingestion.')
    argparse.add_argument('--vep_cache_assembly_name', required=False, type=str,
                          help='The assembly name used in the VEP cache to help the script to find the correct cache '
                               'to use. This should be only used rarely when the script cannot find the VEP cache but '
                               'we know it exists.')
    argparse.add_argument('--resume', action='store_true', default=False,
                          help='Whether to resume an existing Nextflow process within ingestion.')
    argparse.add_argument('--nextflow_config', type=str, required=False,
                          help='Path to the configuration file that will be applied to the Nextflow process. '
                               'This will override other nextflow configuration files on the filesystem')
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

    with SubmissionIngestion(args.submission_id, nextflow_config=args.nextflow_config) as ingestion:
        ingestion.upgrade_to_new_version_if_needed()
        try:
            ingestion.run_ingestion_and_qc_result(
                tasks=args.tasks,
                vep_cache_assembly_name=args.vep_cache_assembly_name,
                resume=args.resume
            )
        except Exception as e:
            ingestion.update_submission_status(sub_cli_utils.INGESTION, sub_cli_utils.FAILURE)
            raise e


if __name__ == "__main__":
    main()
