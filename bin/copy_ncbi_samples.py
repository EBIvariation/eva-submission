#!/usr/bin/env python

# Copyright 2026 EMBL - European Bioinformatics Institute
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

import argparse
import csv
import json
import logging

from ebi_eva_common_pyutils.biosamples_communicators import WebinHALCommunicator
from ebi_eva_common_pyutils.config import cfg
from ebi_eva_common_pyutils.logger import logging_config as log_cfg

from eva_submission.biosample_submission.ncbi_sample_copier import fetch_ncbi_biosamples, \
    find_existing_ebi_sample, convert_ncbi_to_ebi_sample, NcbiSampleCopySubmitter
from eva_submission.submission_config import load_config

logger = log_cfg.get_logger(__name__)

CREATED = 'created'
NOT_FOUND_IN_NCBI = 'not_found_in_ncbi'
TO_BE_CREATED = 'to_be_created'
NOT_CREATED = 'not_created'


def read_accessions(accessions, accessions_file):
    all_accessions = list(accessions or [])
    if accessions_file:
        with open(accessions_file) as open_file:
            all_accessions.extend(line.strip() for line in open_file if line.strip())
    # Remove duplicates but keep the order
    return list(dict.fromkeys(all_accessions))


def copy_ncbi_samples(ncbi_accessions, communicator, dry_run=False, dry_run_output=None):
    """
    Copy NCBI BioSamples that are not in EBI BioSamples yet.
    Returns a list of (NCBI accession, EBI accession, status).
    """
    results = {}
    accessions_to_copy = []
    for ncbi_accession in ncbi_accessions:
        status, ebi_accession = find_existing_ebi_sample(communicator, ncbi_accession)
        if status:
            logger.info(f'{ncbi_accession} is {status} as {ebi_accession}')
            results[ncbi_accession] = (ebi_accession, status)
        else:
            accessions_to_copy.append(ncbi_accession)

    ncbi_accession_to_biosample = {}
    if accessions_to_copy:
        ncbi_accession_to_biosample, not_retrieved = fetch_ncbi_biosamples(
            accessions_to_copy, api_key=cfg.get('eutils_api_key')
        )
        for ncbi_accession in not_retrieved:
            logger.error(f'{ncbi_accession} could not be retrieved from NCBI')
            results[ncbi_accession] = (None, NOT_FOUND_IN_NCBI)

    if ncbi_accession_to_biosample:
        if dry_run:
            converted_samples = {
                ncbi_accession: convert_ncbi_to_ebi_sample(biosample)
                for ncbi_accession, biosample in ncbi_accession_to_biosample.items()
            }
            if dry_run_output:
                with open(dry_run_output, 'w') as open_file:
                    json.dump(converted_samples, open_file, indent=2)
            for ncbi_accession in converted_samples:
                results[ncbi_accession] = (None, TO_BE_CREATED)
        else:
            sample_submitter = NcbiSampleCopySubmitter({})
            for ncbi_accession, biosample in ncbi_accession_to_biosample.items():
                # Submit one sample at a time so that a sample rejected by BioSamples does not stop the others
                sample_submitter.ncbi_accession_to_biosample = {ncbi_accession: biosample}
                try:
                    ebi_accession = sample_submitter.submit_to_bioSamples().get(ncbi_accession)
                except Exception as e:
                    logger.error(f'Failed to copy {ncbi_accession}: {e}')
                    ebi_accession = None
                results[ncbi_accession] = (ebi_accession, CREATED if ebi_accession else NOT_CREATED)

    return [(ncbi_accession, *results[ncbi_accession]) for ncbi_accession in ncbi_accessions]


def main():
    arg_parser = argparse.ArgumentParser(
        description='Copy NCBI BioSamples that do not exist in EBI BioSamples into new EBI BioSamples. '
                    'The new samples keep all the properties of the NCBI samples and have a "copied from" '
                    'property containing the NCBI accession.')
    arg_parser.add_argument('--accessions', nargs='+', help='NCBI BioSample accessions to copy')
    arg_parser.add_argument('--accessions_file', help='File containing one NCBI BioSample accession per line')
    arg_parser.add_argument('--output', required=True,
                            help='CSV file that will contain the NCBI accession, the EBI accession and the status '
                                 'of each sample (created, already_in_ebi, previously_copied, not_found_in_ncbi, '
                                 'not_created or to_be_created in dry run mode)')
    arg_parser.add_argument('--dry_run', action='store_true', default=False,
                            help='Do not create the samples. Write the samples that would be created in a JSON file '
                                 'next to the output (<output>.json)')
    arg_parser.add_argument('--debug', action='store_true', default=False,
                            help='Set the script to output logging information at debug level')
    args = arg_parser.parse_args()

    if not args.accessions and not args.accessions_file:
        arg_parser.error('Provide --accessions or --accessions_file')

    log_cfg.add_stdout_handler(level=logging.DEBUG if args.debug else logging.INFO)

    # Load the config_file from default location
    load_config()
    communicator = WebinHALCommunicator(
        cfg.query('biosamples', 'webin_url'), cfg.query('biosamples', 'bsd_url'),
        cfg.query('biosamples', 'webin_username'), cfg.query('biosamples', 'webin_password')
    )
    ncbi_accessions = read_accessions(args.accessions, args.accessions_file)
    results = copy_ncbi_samples(ncbi_accessions, communicator, dry_run=args.dry_run,
                                dry_run_output=args.output + '.json' if args.dry_run else None)
    with open(args.output, 'w', newline='') as open_file:
        writer = csv.writer(open_file)
        writer.writerow(['ncbi_accession', 'ebi_accession', 'status'])
        writer.writerows(results)


if __name__ == '__main__':
    main()
