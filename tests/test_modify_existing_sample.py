import json
import os
import shutil
import tempfile
from unittest import TestCase
from unittest.mock import patch

from bin.modify_existing_sample import XlsxExistingSampleParser, parse_sample_attribute_csv, resolve_accessions
from eva_submission.evapro.populate_evapro import EvaProjectLoader
from eva_submission.biosample_submission.biosamples_submitters import SampleJSONSubmitter
from eva_submission.eload_utils import convert_spreadsheet_to_json


class TestModifyExistingSample(TestCase):
    top_dir = os.path.dirname(os.path.dirname(__file__))
    resources_folder = os.path.join(os.path.dirname(__file__), 'resources')

    def setUp(self):
        self.metadata_xlsx = os.path.join(self.resources_folder, 'brokering', 'EVA_Submission_metadata_to_modify_sample.xlsx')
        self.metadata_json_file_path = os.path.join( self.resources_folder, 'brokering', 'EVA_Submission_metadata.json')

    def tearDown(self):
        if os.path.exists(self.metadata_json_file_path):
            os.remove(self.metadata_json_file_path)

    def test_convert_all_fields_in_bioSamples(self):
        convert_spreadsheet_to_json(self.metadata_xlsx, self.metadata_json_file_path, xls_parser=XlsxExistingSampleParser)
        with open(self.metadata_json_file_path) as open_file:
            metadata_json = json.load(open_file)
            assert metadata_json['sample'][0] == {
                'analysisAlias': ['HGV analysis'],
                'sampleInVCF': 'sample_A',
                'bioSampleAccession': 'SAMEA000000000',
                'bioSampleObject': {
                    'characteristics': {
                        'bioSampleAccession': [{'text': 'SAMEA000000000'}],
                        'title': [{'text': 'A human sample'}],
                        'description': [{'text': 'A human sample tested under condition X'}],
                        'subject': [{'text': 'sample_B'}],
                        'taxId': [{'text': '9606'}],
                        'scientific name': [{'text': 'Homo sapiens'}],
                        'commonName': [{'text': 'Human'}],
                        'sex': [{'text': 'Male'}],
                        'population': [{'text': 'Welsh'}],
                        'collected_by': [{'text': 'Joe Bloggs'}],
                        'collection date': [{'text': '2025-02-01'}],
                        'geographic location (country and/or sea)': [{'text': 'United Kingdom'}],
                        'geographic location (region and locality)': [{'text': 'Wales'}],
                        'species': [{'text': 'Homo sapiens'}]
                    },
                    'name': 'my_public_sample_name'
                }
            }

    def test_convert_to_biosamples_for_derive(self):
        convert_spreadsheet_to_json(self.metadata_xlsx, self.metadata_json_file_path, xls_parser=XlsxExistingSampleParser)
        with open(self.metadata_json_file_path) as open_file:
            metadata_json = json.load(open_file)
            sample_submitter = SampleJSONSubmitter(metadata_json, submit_type=('derive',))
            source_sample_json, sample_name_from_metadata, sample_accession = next(sample_submitter._convert_metadata())
            assert source_sample_json['accession'] == 'SAMEA000000000'
            assert sample_accession is None


class TestModifyExistingSampleFromCsv(TestCase):

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp_dir)

    def _write_csv(self, content):
        csv_path = os.path.join(self.tmp_dir, 'samples.csv')
        with open(csv_path, 'w') as open_file:
            open_file.write(content)
        return csv_path

    def test_parse_csv_with_accessions(self):
        csv_path = self._write_csv(
            'sample_accession,sex,breed\n'
            'SAMEA0000001,male,Angus\n'
            'SAMEA0000002, female ,\n'
        )
        id_type, rows = parse_sample_attribute_csv(csv_path)
        assert id_type == 'sample_accession'
        assert rows == [
            ('SAMEA0000001', {'sex': 'male', 'breed': 'Angus'}),
            ('SAMEA0000002', {'sex': 'female'}),
        ]
        assert resolve_accessions(id_type, rows) == [
            (None, 'SAMEA0000001', {'sex': 'male', 'breed': 'Angus'}),
            (None, 'SAMEA0000002', {'sex': 'female'}),
        ]

    def test_parse_csv_with_names(self):
        csv_path = self._write_csv('breed,sample_name\nAngus,sample_A\n')
        id_type, rows = parse_sample_attribute_csv(csv_path)
        assert id_type == 'sample_name'
        assert rows == [('sample_A', {'breed': 'Angus'})]
        with patch.object(EvaProjectLoader, 'get_sample_accessions_for_names',
                          return_value={'sample_A': 'SAMEA0000001'}) as m_get_accessions:
            assert resolve_accessions(id_type, rows, 'PRJEB1') == [('sample_A', 'SAMEA0000001', {'breed': 'Angus'})]
            m_get_accessions.assert_called_once_with('PRJEB1', ['sample_A'])

    def test_resolve_names_requires_project(self):
        with self.assertRaises(ValueError):
            resolve_accessions('sample_name', [('sample_A', {'breed': 'Angus'})])

    def test_parse_csv_without_identifier(self):
        csv_path = self._write_csv('name,breed\nsample_A,Angus\n')
        with self.assertRaises(ValueError):
            parse_sample_attribute_csv(csv_path)

    def test_parse_csv_with_two_identifiers(self):
        csv_path = self._write_csv('sample_name,sample_accession,breed\nsample_A,SAMEA0000001,Angus\n')
        with self.assertRaises(ValueError):
            parse_sample_attribute_csv(csv_path)

    def test_parse_csv_with_duplicated_sample(self):
        csv_path = self._write_csv('sample_name,breed\nsample_A,Angus\nsample_A,Hereford\n')
        with self.assertRaises(ValueError):
            parse_sample_attribute_csv(csv_path)
