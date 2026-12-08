import os
import shutil
from datetime import datetime, date

import requests
from ebi_eva_common_pyutils.config import cfg
from ebi_eva_common_pyutils.logger import logging_config as log_cfg
from retry import retry

logger = log_cfg.get_logger(__name__)

# Submission statuses
OPEN = 'OPEN'
UPLOADED = 'UPLOADED'
COMPLETED = 'COMPLETED'
TIMEOUT = 'TIMEOUT'
FAILED = 'FAILED'
CANCELLED = 'CANCELLED'
PROCESSING = 'PROCESSING'

# Processing steps
VALIDATION = 'VALIDATION'
BROKERING = 'BROKERING'
INGESTION = 'INGESTION'
PROCESSING_STEPS = [VALIDATION, BROKERING, INGESTION]

# Processing statuses
READY_FOR_PROCESSING = 'READY_FOR_PROCESSING'
FAILURE = 'FAILURE'
SUCCESS = 'SUCCESS'
RUNNING = 'RUNNING'
ON_HOLD = 'ON_HOLD'
PROCESSING_STATUS = [READY_FOR_PROCESSING, FAILURE, SUCCESS, RUNNING, ON_HOLD]
SUBMISSION_STATUS = [OPEN, UPLOADED, COMPLETED, TIMEOUT, FAILED, CANCELLED, PROCESSING]

VCF_PATH_KEYS = ('submittedFile', 'brokeredFile', 'csiFile')


def sub_ws_auth():
    return (
        cfg.query('submissions', 'webservice', 'admin_username'),
        cfg.query('submissions', 'webservice', 'admin_password')
    )


def sub_ws_url_build(*args, **kwargs):
    url = cfg.query('submissions', 'webservice', 'url') + '/' + '/'.join(args)
    if kwargs:
        query_params = []
        for k, v in kwargs.items():
            if isinstance(v, list):
                query_params.extend([f'{k}={v2}' for v2 in v])
            else:
                query_params.append(f'{k}={v}')
        return url + '?' + '&'.join(query_params)
    else:
        return url


@retry(tries=5, backoff=2, jitter=.5)
def get_from_sub_ws(url):
    response = requests.get(url, auth=sub_ws_auth())
    response.raise_for_status()
    return response.json()


@retry(tries=5, backoff=2, jitter=.5)
def put_to_sub_ws(url, json_data=None):
    response = requests.put(url, auth=sub_ws_auth(), json=json_data)
    response.raise_for_status()
    if not response.text:
        return None
    return response.json()

def fetch_submission_from_eload(eload_id):
    response = get_from_sub_ws(sub_ws_url_build('admin', 'submissions', eloadId=eload_id, size=1))
    content = response.get('content', [])
    if not content:
        return None
    return content[0]


def fetch_submission(submission_id):
    response = get_from_sub_ws(sub_ws_url_build('admin', 'submissions', submissionId=submission_id, size=1))
    content = response.get('content', [])
    if not content:
        return None
    return content[0]

def get_or_generate_submission_id_for_eload(eload_id, source='email'):
    response = get_from_sub_ws(sub_ws_url_build('admin', 'submission', str(eload_id), 'submissionId', source=source))
    if not response:
        return None
    return response.get('submissionId')


def _rename_legacy_config(submission_dir, eload_name, submission_id):
    legacy_config = os.path.join(submission_dir, f'.{eload_name}_config.yml')
    submission_config = os.path.join(submission_dir, f'.{submission_id}_config.yml')

    if os.path.exists(legacy_config):
        if os.path.exists(submission_config):
            raise FileExistsError(f'Both legacy and submission config files exist: '
                                  f'{legacy_config}, {submission_config}'
                                  )
        os.rename(legacy_config, submission_config)


def _move_eload_directory_and_create_symlink(parent_dir, eload_id, submission_id):
    os.makedirs(parent_dir, exist_ok=True)

    eload_name = f'ELOAD_{eload_id}'
    eload_dir, submission_dir = _paths(parent_dir, eload_id, submission_id)

    # Validate an existing symlink and remain idempotent.
    if os.path.islink(eload_dir):
        _ensure_eload_symlink(parent_dir, eload_id, submission_id)
        _rename_legacy_config(submission_dir, eload_name, submission_id)
        return

    if os.path.lexists(eload_dir):
        if not os.path.isdir(eload_dir):
            raise ValueError(f'{eload_dir} exists and is not a directory')

        if os.path.lexists(submission_dir):
            raise FileExistsError(f'Cannot move {eload_dir} to {submission_dir}: 'f'destination already exists')

        shutil.move(eload_dir, submission_dir)

        _rename_legacy_config(submission_dir, eload_name, submission_id)

    # Handles both:
    # 1. The directory was just moved.
    # 2. No legacy ELOAD directory existed.
    _ensure_eload_symlink(parent_dir, eload_id, submission_id)


def create_eload_symlinks(eload_id, submission_id):
    for parent_dir in (cfg['submissions_dir'],cfg['nobackup_submissions_dir']):
        _ensure_eload_symlink(parent_dir,eload_id,submission_id)


def move_eload_directories_and_create_symlinks(eload_id, submission_id):
    for parent_dir in (cfg['submissions_dir'], cfg['nobackup_submissions_dir']):
        _move_eload_directory_and_create_symlink(parent_dir, eload_id, submission_id)


def _paths(parent_dir, eload_id, submission_id):
    eload_dir = os.path.join(parent_dir, f'ELOAD_{eload_id}')
    submission_dir = os.path.join(parent_dir, submission_id)
    return eload_dir, submission_dir


def _ensure_eload_symlink(parent_dir, eload_id, submission_id):
    eload_dir, submission_dir = _paths(parent_dir, eload_id, submission_id)

    if not os.path.isdir(submission_dir):
        raise FileNotFoundError(f'Submission directory does not exist: {submission_dir}')

    if os.path.islink(eload_dir):
        os.unlink(eload_dir)
    elif os.path.lexists(eload_dir):
        raise FileExistsError(f'Cannot create symlink {eload_dir}: path already exists')

    os.symlink(submission_id, eload_dir, target_is_directory=True)


def resolve_submission_ids(submission_id=None, eload_id=None, *, create_if_missing=False):
    if (submission_id is None) == (eload_id is None):
        raise ValueError('Specify exactly one of submission_id or eload_id')

    if submission_id is not None:
        submission = fetch_submission(submission_id)
        if not submission:
            return None, None
        return submission_id, submission.get('eloadId')

    if create_if_missing:
        return get_or_generate_submission_id_for_eload(eload_id), eload_id

    submission_obj = fetch_submission_from_eload(eload_id)
    return (submission_obj or {}).get('submissionId'), eload_id


def resolve_submission_id_and_move_eload_directories(submission_id=None, eload_id=None):
    submission_id, eload_id = resolve_submission_ids(submission_id=submission_id, eload_id=eload_id)
    if submission_id and eload_id is not None:
        move_eload_directories_and_create_symlinks(eload_id, submission_id)
    return submission_id


def update_tracking_details(submission_id, release_date=None, project_accession=None,
                            rt_link=None, metadata_json_file=None, project_title=None, project_taxonomies=None,
                            analyses=None):
    if isinstance(release_date, datetime):
        release_date = release_date.date().isoformat()
    elif isinstance(release_date, date):
        release_date = release_date.isoformat()

    candidates = {
        'releaseDate': release_date,
        'projectAccession': project_accession,
        'rtLink': rt_link,
        'metadataJsonFile': _to_abs(metadata_json_file),
        'projectTitle': project_title,
        'projectTaxonomies': project_taxonomies,
        'analyses': _absolutise_analyses(analyses)
    }
    body = {key: value for key, value in candidates.items() if value}

    if body:
        try:
            put_to_sub_ws(sub_ws_url_build('admin', 'submission', submission_id, 'trackingDetails'), body)
        except Exception as e:
            logger.warning(f'Could not update submission tracking details for {submission_id}. Error {e}')
    else:
        logger.info(f'No submission tracking details to update for {submission_id}')


def _to_abs(path):
    return os.path.realpath(path) if path else path


def _absolutise_analyses(analyses):
    if not analyses:
        return analyses
    result = []
    for analysis in analyses:
        analysis = dict(analysis)
        if analysis.get('vcfs'):
            analysis['vcfs'] = [
                {k: (_to_abs(v) if k in VCF_PATH_KEYS else v) for k, v in vcf.items()}
                for vcf in analysis['vcfs']
            ]
        result.append(analysis)
    return result


def get_processing_state(submission_id):
    try:
        url = sub_ws_url_build('admin', 'submission-process', submission_id)
        response = requests.get(url, auth=sub_ws_auth(), timeout=60)
        response.raise_for_status()
        if response.status_code == 204:
            logger.warning(f'No processing state available for {submission_id}: {response.text}')
            return None, None
        state = response.json() if response.text else {}
        return state.get('step'), state.get('status')
    except Exception as e:
        logger.error(f'Could not retrieve the processing state for {submission_id}. Error {e}')
    return None, None


def get_tracking_details(submission_id):
    try:
        url = sub_ws_url_build('admin', 'submission', str(submission_id), 'trackingDetails')
        response = requests.get(url, auth=sub_ws_auth(), timeout=60)
        response.raise_for_status()
        if not response.text:
            return None
        return response.json()
    except Exception as e:
        logger.warning(f'Could not retrieve submission tracking details for {submission_id}. Error {e}')
        return None


def delete_tracking_details(submission_id):
    try:
        url = sub_ws_url_build('admin', 'submission', str(submission_id), 'trackingDetails')
        response = requests.delete(url, auth=sub_ws_auth(), timeout=60)
        if response.status_code == 404:
            logger.warning(f'No tracking details exists for submission {submission_id}')
            return None
        response.raise_for_status()
    except Exception as e:
        logger.warning(f'Could not delete submission tracking details for {submission_id}. Error {e}')
        return None
