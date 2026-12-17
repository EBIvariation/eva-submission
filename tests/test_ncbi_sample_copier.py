import os
import xml.etree.ElementTree as ElementTree
from unittest import TestCase
from unittest.mock import patch, Mock

from ebi_eva_common_pyutils.biosamples_communicators import WebinHALCommunicator

from bin.copy_ncbi_samples import copy_ncbi_samples
from eva_submission.biosample_submission.ncbi_sample_copier import convert_ncbi_to_ebi_sample, \
    fetch_ncbi_biosamples, find_existing_ebi_sample, NcbiSampleCopySubmitter

resources_folder = os.path.join(os.path.dirname(__file__), 'resources', 'ncbi_biosamples')


def read_xml(accession):
    with open(os.path.join(resources_folder, f'{accession}.xml')) as open_file:
        return open_file.read()


def get_biosample(accession):
    return ElementTree.fromstring(read_xml(accession)).find('BioSample')


def mock_response(text):
    response = Mock(text=text)
    response.raise_for_status = Mock()
    return response


class TestConvertNcbiToEbiSample(TestCase):

    def test_convert_sample_with_geo_location(self):
        sample = convert_ncbi_to_ebi_sample(get_biosample('SAMN25611553'))
        characteristics = sample.pop('characteristics')
        sample.pop('release')
        assert sample == {
            'name': 'CTR_4',
            'taxId': 9615,
            'externalReferences': [{'url': 'https://www.ncbi.nlm.nih.gov/biosample/SAMN25611553'}],
            'organization': [{'Name': 'AREA Science Park'}],
        }
        # Description and organism
        assert characteristics['title'] == [{'text': 'snt_50_4'}]
        assert characteristics['description'][0]['text'].startswith('Fibroblast grown in vitro')
        assert characteristics['organism'] == [{
            'text': 'Canis lupus familiaris', 'ontologyTerms': ['http://purl.obolibrary.org/obo/NCBITaxon_9615']
        }]
        # NCBI and INSDC metadata
        assert characteristics['INSDC center name'] == [{'text': 'AREA Science Park'}]
        assert characteristics['INSDC first public'] == [{'text': '2022-06-17T00:00:00.000'}]
        assert characteristics['INSDC last update'] == [{'text': '2026-08-31T19:31:04.644'}]
        assert characteristics['INSDC status'] == [{'text': 'live'}]
        assert characteristics['NCBI submission model'] == [{'text': 'Model organism or animal'}]
        assert characteristics['NCBI submission package'] == [{'text': 'Model.organism.animal.1.0'}]
        # BioSamples refuses new samples with an SRA accession: only kept as secondary accession
        assert 'SRA accession' not in characteristics
        assert characteristics['INSDC secondary accession'] == [{'text': 'SRS11866023'}]
        assert 'External Id' not in characteristics
        # Original attributes are kept, including the ones without harmonized name
        for name, value in [('collection_date', '2019-10-09'), ('geo_loc_name', 'Italy: North East'),
                            ('tissue', 'Fibroblast'), ('sex', 'not applicable'),
                            ('replicate', 'biological replicate 8')]:
            assert characteristics[name] == [{'text': value, 'tag': 'attribute'}]
        # ENA checklist fields added next to the original
        assert characteristics['collection date'] == [{'text': '2019-10-09'}]
        assert characteristics['geographic location (country and/or sea)'] == [{'text': 'Italy'}]
        assert characteristics['geographic location (region and locality)'] == [{'text': 'North East'}]
        # Tracking
        assert characteristics['copied from'] == [{'text': 'SAMN25611553'}]
        assert characteristics['last_updated_by'] == [{'text': 'EVA'}]
        # Contacts are not copied
        assert 'contact' not in sample

    def test_convert_sample_without_geo_location(self):
        sample = convert_ncbi_to_ebi_sample(get_biosample('SAMN02953603'))
        characteristics = sample['characteristics']
        # No sample name: use the accession
        assert sample['name'] == 'SAMN02953603'
        assert 'description' not in characteristics
        assert characteristics['breed'] == [{'text': 'boxer', 'tag': 'attribute'}]
        assert characteristics['collection date'] == [{'text': 'not provided'}]
        assert characteristics['geographic location (country and/or sea)'] == [{'text': 'not provided'}]
        assert 'geographic location (region and locality)' not in characteristics

    def test_convert_missing_values(self):
        xml = read_xml('SAMN25611553').replace('>2019-10-09<', '>missing<').replace('>Italy: North East<', '>missing<')
        sample = convert_ncbi_to_ebi_sample(ElementTree.fromstring(xml).find('BioSample'))
        characteristics = sample['characteristics']
        assert characteristics['collection_date'] == [{'text': 'missing', 'tag': 'attribute'}]
        assert characteristics['collection date'] == [{'text': 'not provided'}]
        assert characteristics['geographic location (country and/or sea)'] == [{'text': 'not provided'}]
        assert 'geographic location (region and locality)' not in characteristics


class TestFetchNcbiBiosamples(TestCase):

    def test_fetch(self):
        with patch('eva_submission.biosample_submission.ncbi_sample_copier.requests.get',
                   return_value=mock_response(read_xml('SAMN25611553'))) as m_get:
            accession_to_biosample, not_retrieved = fetch_ncbi_biosamples(['SAMN25611553', 'SAMN00000000'],
                                                                          api_key='key')
        assert list(accession_to_biosample) == ['SAMN25611553']
        assert not_retrieved == ['SAMN00000000']
        params = m_get.call_args.kwargs['params']
        assert params['id'] == 'SAMN25611553,SAMN00000000'
        assert params['db'] == 'biosample'
        assert params['api_key'] == 'key'

    def test_fetch_not_live(self):
        xml = read_xml('SAMN25611553').replace('status="live"', 'status="suppressed"')
        with patch('eva_submission.biosample_submission.ncbi_sample_copier.requests.get',
                   return_value=mock_response(xml)):
            accession_to_biosample, not_retrieved = fetch_ncbi_biosamples(['SAMN25611553'])
        assert accession_to_biosample == {}
        assert not_retrieved == ['SAMN25611553']


class TestFindExistingEbiSample(TestCase):

    def test_already_in_ebi(self):
        communicator = Mock(follows_link=Mock(return_value={'accession': 'SAMN25611553'}))
        assert find_existing_ebi_sample(communicator, 'SAMN25611553') == ('already_in_ebi', 'SAMN25611553')

    def test_previously_copied(self):
        communicator = Mock(follows_link=Mock(side_effect=[
            ValueError('404'),
            {'_embedded': {'samples': [{'accession': 'SAMEA1'}, {'accession': 'SAMEA2'}]}}
        ]))
        assert find_existing_ebi_sample(communicator, 'SAMN25611553') == ('previously_copied', 'SAMEA1')
        communicator.follows_link.assert_called_with(
            'samples', params={'filter': 'attr:copied from:SAMN25611553'}
        )

    def test_not_in_ebi(self):
        communicator = Mock(follows_link=Mock(side_effect=[ValueError('404'), {'_embedded': {'samples': []}}]))
        assert find_existing_ebi_sample(communicator, 'SAMN25611553') == (None, None)


class TestNcbiSampleCopySubmitter(TestCase):

    def test_submit_to_biosamples(self):
        biosample = get_biosample('SAMN25611553')
        expected_sample = convert_ncbi_to_ebi_sample(biosample)
        with patch.object(WebinHALCommunicator, 'follows_link',
                          return_value={'accession': 'SAMEA123', 'name': 'CTR_4'}) as m_follows_link, \
                patch('eva_submission.biosample_submission.ncbi_sample_copier.datetime') as m_datetime:
            m_datetime.now.return_value.isoformat.return_value = expected_sample['release']
            submitter = NcbiSampleCopySubmitter({'SAMN25611553': biosample})
            with patch.object(WebinHALCommunicator, 'communicator_attributes', new={'webinSubmissionAccountId': 'Webin-1'}):
                assert submitter.submit_to_bioSamples() == {'SAMN25611553': 'SAMEA123'}
        posted_sample = dict(expected_sample, webinSubmissionAccountId='Webin-1')
        m_follows_link.assert_any_call('samples', method='POST', json=posted_sample)


class TestCopyNcbiSamples(TestCase):

    def test_copy(self):
        communicator = Mock()
        existing = {
            'SAMN1': ('already_in_ebi', 'SAMN1'),
            'SAMN2': ('previously_copied', 'SAMEA2'),
            'SAMN3': (None, None),
            'SAMN4': (None, None),
            'SAMN5': (None, None),
        }
        ncbi_samples = {'SAMN3': Mock(), 'SAMN5': Mock()}
        submit_results = [{'SAMN3': 'SAMEA3'}, ValueError('rejected')]
        with patch('bin.copy_ncbi_samples.find_existing_ebi_sample', side_effect=lambda c, a: existing[a]), \
                patch('bin.copy_ncbi_samples.fetch_ncbi_biosamples', return_value=(ncbi_samples, ['SAMN4'])) as m_fetch, \
                patch.object(NcbiSampleCopySubmitter, '__init__', return_value=None), \
                patch.object(NcbiSampleCopySubmitter, 'submit_to_bioSamples', side_effect=submit_results):
            results = copy_ncbi_samples(['SAMN1', 'SAMN2', 'SAMN3', 'SAMN4', 'SAMN5'], communicator)
        m_fetch.assert_called_once()
        assert m_fetch.call_args.args[0] == ['SAMN3', 'SAMN4', 'SAMN5']
        assert results == [
            ('SAMN1', 'SAMN1', 'already_in_ebi'),
            ('SAMN2', 'SAMEA2', 'previously_copied'),
            ('SAMN3', 'SAMEA3', 'created'),
            ('SAMN4', None, 'not_found_in_ncbi'),
            ('SAMN5', None, 'not_created'),
        ]

    def test_copy_dry_run(self):
        biosample = get_biosample('SAMN25611553')
        with patch('bin.copy_ncbi_samples.find_existing_ebi_sample', return_value=(None, None)), \
                patch('bin.copy_ncbi_samples.fetch_ncbi_biosamples',
                      return_value=({'SAMN25611553': biosample}, [])), \
                patch.object(NcbiSampleCopySubmitter, 'submit_to_bioSamples') as m_submit:
            results = copy_ncbi_samples(['SAMN25611553'], Mock(), dry_run=True)
        m_submit.assert_not_called()
        assert results == [('SAMN25611553', None, 'to_be_created')]
