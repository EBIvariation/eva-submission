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
"""
Copy NCBI BioSamples that are not mirrored in EBI BioSamples into new EBI BioSamples.
The copies keep all the properties of the NCBI sample, named as EBI BioSamples names them when it imports NCBI
samples, and record the NCBI accession they were copied from.
"""
import xml.etree.ElementTree as ElementTree
from datetime import datetime

import requests
from ebi_eva_common_pyutils.logger import logging_config as log_cfg
from ebi_eva_common_pyutils.ncbi_utils import efetch_url
from retry import retry

from eva_submission.biosample_submission.biosamples_submitters import SampleSubmitter, ACCESSION_PROP, \
    CHARACTERISTICS_PROP, LAST_UPDATED_BY_PROP, RELEASE_PROP, TAX_ID_PROP, SRA_ACCESSION_PROP

logger = log_cfg.get_logger(__name__)

COPIED_FROM_PROP = 'copied from'
NCBI_BIOSAMPLE_URL = 'https://www.ncbi.nlm.nih.gov/biosample/'
NCBI_BATCH_SIZE = 200
NOT_PROVIDED = 'not provided'
# NCBI values meaning that no value is available that are not accepted by the ENA checklist
NCBI_MISSING_VALUES = {'missing', ''}

ALREADY_IN_EBI = 'already_in_ebi'
PREVIOUSLY_COPIED = 'previously_copied'


@retry(tries=3, delay=2, backoff=1.2, jitter=(1, 3))
def _efetch_biosamples(accessions, api_key=None):
    payload = {'db': 'biosample', 'id': ','.join(accessions), 'retmode': 'xml'}
    if api_key:
        payload['api_key'] = api_key
    response = requests.get(efetch_url, params=payload)
    response.raise_for_status()
    return response.text


def fetch_ncbi_biosamples(accessions, api_key=None):
    """
    Retrieve the BioSamples definitions from NCBI.
    Returns a dict of accession to BioSample XML element for the samples that are live,
    and the list of accessions that could not be retrieved or are not live.
    """
    accessions = list(dict.fromkeys(accessions))
    accession_to_biosample = {}
    for start in range(0, len(accessions), NCBI_BATCH_SIZE):
        xml_text = _efetch_biosamples(accessions[start:start + NCBI_BATCH_SIZE], api_key=api_key)
        if not xml_text.strip():
            continue
        root = ElementTree.fromstring(xml_text)
        for biosample in root.iter('BioSample'):
            accession = biosample.get('accession')
            status = biosample.find('Status')
            status = status.get('status') if status is not None else None
            if status != 'live':
                logger.warning(f'NCBI BioSample {accession} has status {status}: it will not be copied')
                continue
            accession_to_biosample[accession] = biosample
    not_retrieved = [accession for accession in accessions if accession not in accession_to_biosample]
    return accession_to_biosample, not_retrieved


def _text(element, path):
    found = element.find(path)
    if found is not None and found.text and found.text.strip():
        return found.text.strip()
    return None


def _characteristic(value, tag=None, ontology_terms=None):
    characteristic = {'text': value}
    if ontology_terms:
        characteristic['ontologyTerms'] = ontology_terms
    if tag:
        characteristic['tag'] = tag
    return [characteristic]


def _ena_value(value):
    if value is None or value.strip().lower() in NCBI_MISSING_VALUES:
        return NOT_PROVIDED
    return value.strip()


def convert_ncbi_to_ebi_sample(biosample):
    """
    Convert an NCBI BioSample XML element into a BioSample JSON that can be submitted to EBI BioSamples.
    All the original properties are kept, named the way EBI BioSamples names them when it imports NCBI samples.
    The fields required by the ENA default checklist are added next to them.
    """
    accession = biosample.get('accession')
    characteristics = {}

    # Identifiers
    sample_name = None
    sra_accession = None
    for sample_id in biosample.findall('Ids/Id'):
        if sample_id.get('db_label') == 'Sample name' and sample_id.text:
            sample_name = sample_id.text.strip()
        elif sample_id.get('db') == 'SRA' and sample_id.text:
            sra_accession = sample_id.text.strip()

    # Description
    title = _text(biosample, 'Description/Title')
    if title:
        characteristics['title'] = _characteristic(title)
    paragraphs = [p.text.strip() for p in biosample.findall('Description/Comment/Paragraph') if p.text and p.text.strip()]
    if paragraphs:
        characteristics['description'] = _characteristic('\n'.join(paragraphs))
    organism = biosample.find('Description/Organism')
    tax_id = None
    if organism is not None:
        tax_id = organism.get('taxonomy_id')
        organism_name = organism.get('taxonomy_name') or _text(organism, 'OrganismName')
        if organism_name:
            ontology_terms = [f'http://purl.obolibrary.org/obo/NCBITaxon_{tax_id}'] if tax_id else None
            characteristics['organism'] = _characteristic(organism_name, ontology_terms=ontology_terms)

    # NCBI and INSDC metadata
    owner_name = _text(biosample, 'Owner/Name')
    status = biosample.find('Status')
    metadata = {
        'INSDC center name': owner_name,
        'INSDC first public': biosample.get('publication_date'),
        'INSDC last update': biosample.get('last_update'),
        'INSDC status': status.get('status') if status is not None else None,
        'NCBI submission model': _text(biosample, 'Models/Model'),
        'NCBI submission package': _text(biosample, 'Package'),
        # BioSamples rejects new samples that contain an SRA accession ("SRA accession" is auto-generated)
        # so the SRA accession of the NCBI sample is only kept as a secondary accession
        'INSDC secondary accession': sra_accession,
    }
    for key, value in metadata.items():
        if value:
            characteristics[key] = _characteristic(value)

    # Attributes are kept under their original name
    attributes = {}
    for attribute in biosample.findall('Attributes/Attribute'):
        name = attribute.get('attribute_name')
        value = (attribute.text or '').strip()
        if name and value:
            attributes[name] = value
            characteristics[name] = _characteristic(value, tag='attribute')

    # Fields from the ENA default checklist, required for validation, added next to the original attributes
    if 'collection date' not in characteristics:
        characteristics['collection date'] = _characteristic(_ena_value(attributes.get('collection_date')))
    if 'geographic location (country and/or sea)' not in characteristics:
        geo_loc_name = attributes.get('geo_loc_name')
        country, region = None, None
        if geo_loc_name:
            country, _, region = geo_loc_name.partition(':')
        characteristics['geographic location (country and/or sea)'] = _characteristic(_ena_value(country))
        if region and region.strip() and 'geographic location (region and locality)' not in characteristics:
            characteristics['geographic location (region and locality)'] = _characteristic(region.strip())

    # Make sure that no attribute provides an SRA accession either
    characteristics.pop(SRA_ACCESSION_PROP, None)

    # Tracking of the original sample
    characteristics[COPIED_FROM_PROP] = _characteristic(accession)
    characteristics[LAST_UPDATED_BY_PROP] = _characteristic('EVA')

    sample = {
        'name': sample_name or accession,
        CHARACTERISTICS_PROP: characteristics,
        'externalReferences': [{'url': NCBI_BIOSAMPLE_URL + accession}],
        RELEASE_PROP: datetime.now().isoformat(),
    }
    if tax_id:
        sample[TAX_ID_PROP] = int(tax_id)
    if owner_name:
        sample['organization'] = [{'Name': owner_name}]
    return sample


def find_existing_ebi_sample(communicator, ncbi_accession):
    """
    Check if the NCBI sample is already in EBI BioSamples, either because it is mirrored by EBI BioSamples or because
    it was copied previously.
    Returns a tuple with the status (already_in_ebi, previously_copied or None) and the EBI accession.
    """
    try:
        sample = communicator.follows_link('samples', join_url=ncbi_accession)
        if sample:
            return ALREADY_IN_EBI, sample.get(ACCESSION_PROP, ncbi_accession)
    except ValueError:
        # 404: The sample is not mirrored in EBI BioSamples
        pass
    response = communicator.follows_link(
        'samples', params={'filter': f'attr:{COPIED_FROM_PROP}:{ncbi_accession}'}
    )
    copies = response.get('_embedded', {}).get('samples', [])
    if copies:
        copy_accessions = [copy.get(ACCESSION_PROP) for copy in copies]
        if len(copy_accessions) > 1:
            logger.warning(f'{ncbi_accession} was copied more than once: {", ".join(copy_accessions)}. '
                           f'Using {copy_accessions[0]}')
        return PREVIOUSLY_COPIED, copy_accessions[0]
    return None, None


class NcbiSampleCopySubmitter(SampleSubmitter):
    """Creates new EBI BioSamples that are copies of NCBI BioSamples."""

    def __init__(self, ncbi_accession_to_biosample):
        """
        :param ncbi_accession_to_biosample: dict of NCBI accession to NCBI BioSample XML element
        """
        super().__init__(submit_type=('create',))
        self.ncbi_accession_to_biosample = ncbi_accession_to_biosample

    def _convert_metadata(self):
        for ncbi_accession, biosample in self.ncbi_accession_to_biosample.items():
            yield convert_ncbi_to_ebi_sample(biosample), ncbi_accession, None

    def check_submit_done(self):
        return False

    def already_submitted_sample_names_to_accessions(self):
        return {}

    def all_sample_names(self):
        return list(self.ncbi_accession_to_biosample)
