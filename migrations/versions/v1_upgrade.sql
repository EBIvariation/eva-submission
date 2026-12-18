CREATE TABLE dbxref (
	dbxref_id SERIAL NOT NULL,
	db VARCHAR(45) NOT NULL,
	id VARCHAR(45) NOT NULL,
	label VARCHAR(250) DEFAULT NULL,
	link_type VARCHAR(100) NOT NULL,
	source_object VARCHAR(100) NOT NULL,
	PRIMARY KEY (dbxref_id),
	UNIQUE (db, id)
);

COMMENT ON TABLE dbxref IS 'List of DBXREFs';

CREATE TABLE eva_referenced_sequence (
	sequence_id SERIAL NOT NULL,
	sequence_accession VARCHAR(45) NOT NULL,
	label VARCHAR(45) DEFAULT NULL,
	ref_name VARCHAR(45) DEFAULT NULL,
	PRIMARY KEY (sequence_id)
);

COMMENT ON TABLE eva_referenced_sequence IS 'Sequences referenced by EVA ';

CREATE TABLE eva_submission_status_cv (
	eva_submission_status_id SERIAL NOT NULL,
	submission_status VARCHAR(500) NOT NULL,
	description VARCHAR(1000),
	PRIMARY KEY (eva_submission_status_id)
);

INSERT INTO eva_submission_status_cv (eva_submission_status_id, submission_status, description)
VALUES (-1,'Submission Private','The submission is private at EVA (e.g. hide parent project)'),
       (0,'Submission Defined','A submission has been initiated, but not files yet received'),
       (1,'Files Received','EVA has receieved the submission files'),
       (2,'VCF File Valid','The VCF files are technically valid'),
       (3,'Meta-data Valid','The required meta-data is complete and correct'),
       (4,'ENA Project Accession Assigned','A project accession has be assigned by ENA'),
       (5,'File submitted to ENA','The VCF files have been submitted to ENA'),
       (6,'ENA Submission Complete','The ENA submission is complete'),
       (7,'EVA Processing Started','The files have started to be processed by EVA'),
       (8,'EVA Processing Complete','The files have completed processing by EVA'),
       (9,'Mongo Loading Started','The data is loading to MongoDB'),
       (10,'Submission Live','The submission is live and public at EVA');

CREATE TABLE experiment_type (
	experiment_type_id SERIAL NOT NULL,
	experiment_type VARCHAR(45) NOT NULL,
	PRIMARY KEY (experiment_type_id)
);

COMMENT ON TABLE experiment_type IS 'Experiment type';

CREATE TABLE file_class_cv (
	file_class_id SERIAL NOT NULL,
	file_class VARCHAR(45) NOT NULL,
	PRIMARY KEY (file_class_id),
	UNIQUE (file_class)
);

COMMENT ON TABLE file_class_cv IS 'List of the file classes EVA stores';

INSERT INTO evapro.file_class_cv (file_class_id, file_class)
VALUES (1, 'submitted');
INSERT INTO evapro.file_class_cv (file_class_id, file_class)
VALUES (2, 'eva_brokered');
INSERT INTO evapro.file_class_cv (file_class_id, file_class)
VALUES (3, 'eva_value_added');
INSERT INTO evapro.file_class_cv (file_class_id, file_class)
VALUES (4, 'fixed_for_eva');

CREATE TABLE linked_project (
	linked_project_id SERIAL NOT NULL,
	project_accession VARCHAR(45) NOT NULL,
	linked_project_accession VARCHAR(45) NOT NULL,
	linked_project_relation VARCHAR(45) NOT NULL,
	link_live_for_eva BOOLEAN DEFAULT false,
	PRIMARY KEY (linked_project_id)
);

CREATE INDEX ix_linked_project_project_accession ON linked_project (project_accession);

COMMENT ON TABLE linked_project IS 'Table allowing a project to link to another project';

CREATE TABLE platform (
	platform_id SERIAL NOT NULL,
	platform VARCHAR(4000) NOT NULL,
	manufacturer VARCHAR(100),
	PRIMARY KEY (platform_id)
);

COMMENT ON TABLE platform IS 'Platform referenced by EVA';

CREATE TABLE project (
	project_accession VARCHAR(45) NOT NULL,
	center_name VARCHAR(250) NOT NULL,
	alias VARCHAR(4000),
	title TEXT DEFAULT NULL,
	description VARCHAR(16000) DEFAULT NULL,
	scope VARCHAR(45) NOT NULL,
	material VARCHAR(45) NOT NULL,
	selection VARCHAR(45) DEFAULT 'other',
	type VARCHAR(45) DEFAULT 'Umbrella' NOT NULL,
	secondary_study_id VARCHAR(45),
	hold_date DATE,
	source_type VARCHAR(10) DEFAULT 'Germline' NOT NULL,
	project_accession_code BIGINT,
	eva_description VARCHAR(4000),
	eva_center_name VARCHAR(4000),
	eva_submitter_link VARCHAR(4000),
	eva_study_accession BIGINT,
	ena_status INTEGER DEFAULT 4,
	eva_status INTEGER DEFAULT 1,
	ena_timestamp TIMESTAMP WITHOUT TIME ZONE,
	eva_timestamp TIMESTAMP WITH TIME ZONE,
	study_type VARCHAR(100),
	PRIMARY KEY (project_accession),
	UNIQUE (project_accession_code)
);

COMMENT ON TABLE project IS 'Table storing the project details (project as assigned by ENA';

CREATE TABLE project_ena_submission (
	project_accession VARCHAR(45) NOT NULL,
	submission_id INTEGER NOT NULL,
	PRIMARY KEY (project_accession, submission_id)
);

CREATE INDEX ix_project_ena_submission_submission_id ON project_ena_submission (submission_id);

CREATE INDEX ix_project_ena_submission_project_accession ON project_ena_submission (project_accession);

COMMENT ON TABLE project_ena_submission IS 'Links the project with the submission';

CREATE TABLE project_eva_submission (
	project_accession VARCHAR(25) NOT NULL,
	old_ticket_id INTEGER NOT NULL,
	eload_id INTEGER,
	old_eva_submission_id INTEGER,
	PRIMARY KEY (project_accession, old_ticket_id)
);

CREATE TABLE sampleset (
	sampleset_id SERIAL NOT NULL,
	submitter_sampleset_id VARCHAR(45) NOT NULL,
	description VARCHAR(45) NOT NULL,
	size VARCHAR(45) NOT NULL,
	population VARCHAR(45) DEFAULT NULL,
	phenotype VARCHAR(45) DEFAULT NULL,
	PRIMARY KEY (sampleset_id)
);

COMMENT ON TABLE sampleset IS 'Submitter defined SAMPLESET';

CREATE TABLE submission (
	submission_id SERIAL NOT NULL,
	submission_accession VARCHAR(45) NOT NULL,
	type VARCHAR(45) NOT NULL,
	action VARCHAR(45) NOT NULL,
	title VARCHAR(1000) DEFAULT NULL,
	notes VARCHAR(1000) DEFAULT NULL,
	date TIMESTAMP WITHOUT TIME ZONE NOT NULL,
	brokered SMALLINT NOT NULL,
	PRIMARY KEY (submission_id),
	UNIQUE (submission_accession)
);

COMMENT ON TABLE submission IS 'Tracks EVA referred ENA Submissions';

CREATE TABLE taxonomy (
	taxonomy_id SERIAL NOT NULL,
	common_name VARCHAR(45) DEFAULT NULL,
	scientific_name VARCHAR(255) DEFAULT NULL NOT NULL,
	taxonomy_code VARCHAR(100),
	eva_name VARCHAR(40),
	PRIMARY KEY (taxonomy_id)
);

COMMENT ON TABLE taxonomy IS 'Taxonomy IDs of species recorded by EVA';

CREATE TABLE url_link (
	url_link_id SERIAL NOT NULL,
	url CHAR(1) NOT NULL,
	label CHAR(1) DEFAULT NULL,
	PRIMARY KEY (url_link_id)
);

COMMENT ON TABLE url_link IS 'Table linking to external urls';

CREATE TABLE sample (
	sample_id SERIAL NOT NULL,
	biosample_accession VARCHAR(45) NOT NULL,
	ena_accession VARCHAR(45) NOT NULL,
	PRIMARY KEY (sample_id)
);

COMMENT ON TABLE sample IS 'Samples referenced by EVA as defined by the submitter';

CREATE TABLE project_counts (
	project_accession VARCHAR,
	etl_count BIGINT,
	estimate_count BIGINT
);

CREATE TABLE project_resource (
	project_accession VARCHAR,
	resource VARCHAR
);

CREATE TABLE experiment_cv (
	experiment_type VARCHAR NOT NULL,
	PRIMARY KEY (experiment_type)
);

COMMENT ON TABLE experiment_cv IS 'The Experiment Type CV from the Analysis XSD';

CREATE TABLE clustered_variant_update (
	clustered_update_id SERIAL NOT NULL,
	taxonomy_id INTEGER NOT NULL,
	assembly_accession VARCHAR NOT NULL,
	source TEXT NOT NULL,
	ingestion_time TIMESTAMP WITH TIME ZONE,
	PRIMARY KEY (clustered_update_id)
);

COMMENT ON TABLE clustered_variant_update IS 'Table storing addition to the submitted or clustered accession';

CREATE TABLE assembly_set (
	assembly_set_id SERIAL NOT NULL,
	taxonomy_id INTEGER NOT NULL,
	assembly_name VARCHAR(64),
	assembly_code VARCHAR(64),
	PRIMARY KEY (assembly_set_id),
	UNIQUE (taxonomy_id, assembly_name),
	FOREIGN KEY(taxonomy_id) REFERENCES taxonomy (taxonomy_id)
);

CREATE TABLE eva_submission (
	eva_submission_id SERIAL NOT NULL,
	eva_submission_status_id INTEGER NOT NULL,
	hold_date DATE,
	PRIMARY KEY (eva_submission_id),
	FOREIGN KEY(eva_submission_status_id) REFERENCES eva_submission_status_cv (eva_submission_status_id) MATCH FULL
);

CREATE TABLE file (
	file_id SERIAL NOT NULL,
	ena_submission_file_id VARCHAR(45) DEFAULT NULL,
	filename VARCHAR(250) NOT NULL,
	file_md5 VARCHAR(250) NOT NULL,
	file_location VARCHAR(250) DEFAULT NULL,
	file_type VARCHAR(250) NOT NULL,
	file_size BIGINT,
	file_class VARCHAR(45) NOT NULL,
	file_version INTEGER NOT NULL,
	is_current SMALLINT NOT NULL,
	ftp_file VARCHAR(250) DEFAULT NULL,
	mongo_load_status SMALLINT DEFAULT 0 NOT NULL,
	eva_submission_file_id VARCHAR(15),
	PRIMARY KEY (file_id),
	FOREIGN KEY(file_class) REFERENCES file_class_cv (file_class) MATCH FULL
);

CREATE UNIQUE INDEX file_ids_name_idx ON file (file_id, ena_submission_file_id, filename);

CREATE INDEX ix_file_filename ON file (filename);

COMMENT ON TABLE file IS 'Stores the files';

CREATE TABLE project_dbxref (
	project_accession VARCHAR(45) NOT NULL,
	dbxref_id INTEGER NOT NULL,
	PRIMARY KEY (project_accession, dbxref_id),
	FOREIGN KEY(dbxref_id) REFERENCES dbxref (dbxref_id)
);

CREATE INDEX ix_project_dbxref_project_accession ON project_dbxref (project_accession);

CREATE INDEX ix_project_dbxref_dbxref_id ON project_dbxref (dbxref_id);

COMMENT ON TABLE project_dbxref IS 'Table linking project to a database ';

CREATE TABLE project_taxonomy (
	project_accession VARCHAR(45) NOT NULL,
	taxonomy_id INTEGER NOT NULL,
	PRIMARY KEY (project_accession, taxonomy_id),
	FOREIGN KEY(project_accession) REFERENCES project (project_accession) MATCH FULL,
	FOREIGN KEY(taxonomy_id) REFERENCES taxonomy (taxonomy_id) MATCH FULL
);

CREATE INDEX ix_project_taxonomy_project_accession ON project_taxonomy (project_accession);

CREATE INDEX ix_project_taxonomy_taxonomy_id ON project_taxonomy (taxonomy_id);

COMMENT ON TABLE project_taxonomy IS 'Table with the taxonomy of a project';

CREATE TABLE project_url_link (
	project_accession VARCHAR(45) NOT NULL,
	url_link_id INTEGER NOT NULL,
	PRIMARY KEY (project_accession, url_link_id),
	FOREIGN KEY(project_accession) REFERENCES project (project_accession),
	FOREIGN KEY(url_link_id) REFERENCES url_link (url_link_id) MATCH FULL
);

CREATE INDEX ix_project_url_link_project_accession ON project_url_link (project_accession);

CREATE INDEX ix_project_url_link_url_link_id ON project_url_link (url_link_id);

COMMENT ON TABLE project_url_link IS 'Links a project to URL links';

CREATE TABLE sample_dbxref (
	sample_id INTEGER NOT NULL,
	dbxref_id INTEGER NOT NULL,
	PRIMARY KEY (sample_id, dbxref_id),
	FOREIGN KEY(sample_id) REFERENCES sample (sample_id),
	FOREIGN KEY(dbxref_id) REFERENCES dbxref (dbxref_id)
);

CREATE INDEX ix_sample_dbxref_sample_id ON sample_dbxref (sample_id);

CREATE INDEX ix_sample_dbxref_dbxref_id ON sample_dbxref (dbxref_id);

COMMENT ON TABLE sample_dbxref IS 'Links SAMPLE to a DBXREF(s)';

CREATE SEQUENCE pro_samp1_seq;

CREATE TABLE project_samples_temp1 (
	project_accession VARCHAR(45) NOT NULL,
	sample_count INTEGER,
	pro_samp1_id INTEGER,
	PRIMARY KEY (project_accession),
	FOREIGN KEY(project_accession) REFERENCES project (project_accession)
);

CREATE INDEX ix_project_samples_temp1_project_accession ON project_samples_temp1 (project_accession);

CREATE TABLE display_experiment_type (
	experiment_type VARCHAR,
	display_type VARCHAR,
	FOREIGN KEY(experiment_type) REFERENCES experiment_cv (experiment_type)
);

CREATE TABLE file_sample (
	file_id INTEGER NOT NULL,
	sample_id INTEGER NOT NULL,
	name_in_file VARCHAR(250) NOT NULL,
	PRIMARY KEY (file_id, sample_id),
	FOREIGN KEY(file_id) REFERENCES file (file_id) MATCH FULL,
	FOREIGN KEY(sample_id) REFERENCES sample (sample_id) MATCH FULL
);

CREATE INDEX ix_file_sample_sample_id ON file_sample (sample_id);

CREATE INDEX ix_file_sample_file_id ON file_sample (file_id);

COMMENT ON TABLE file_sample IS 'Links sample to a file';

CREATE TABLE accessioned_assembly (
	assembly_set_id INTEGER NOT NULL,
	assembly_accession VARCHAR(25) NOT NULL,
	assembly_chain VARCHAR(25) NOT NULL,
	assembly_version INTEGER NOT NULL,
	PRIMARY KEY (assembly_set_id, assembly_accession),
	FOREIGN KEY(assembly_set_id) REFERENCES assembly_set (assembly_set_id)
);

CREATE TABLE analysis (
	analysis_accession VARCHAR(45) NOT NULL,
	title VARCHAR(1000) NOT NULL,
	alias VARCHAR(1000) NOT NULL,
	description VARCHAR(12000) DEFAULT NULL,
	center_name VARCHAR(500) DEFAULT NULL,
	date TIMESTAMP WITHOUT TIME ZONE,
	vcf_reference VARCHAR(250),
	vcf_reference_accession VARCHAR(25),
	hidden_in_eva INTEGER DEFAULT 0,
	assembly_set_id INTEGER,
	PRIMARY KEY (analysis_accession),
	FOREIGN KEY(assembly_set_id) REFERENCES assembly_set (assembly_set_id)
);

COMMENT ON TABLE analysis IS 'Table detailing analyses administered by the EVA';

CREATE TABLE browsable_file (
	file_id INTEGER NOT NULL,
	ena_submission_file_id VARCHAR(45),
	filename VARCHAR(250) NOT NULL,
	loaded BOOLEAN DEFAULT false NOT NULL,
	eva_release VARCHAR(50) DEFAULT 'Unreleased' NOT NULL,
	deleted BOOLEAN DEFAULT false NOT NULL,
	eva_release_deleted VARCHAR(50) DEFAULT 'None' NOT NULL,
	project_accession VARCHAR(25),
	loaded_assembly VARCHAR(500),
	assembly_set_id INTEGER,
	PRIMARY KEY (file_id, loaded, eva_release),
	FOREIGN KEY(file_id) REFERENCES file (file_id),
	FOREIGN KEY(assembly_set_id) REFERENCES assembly_set (assembly_set_id)
);

CREATE UNIQUE INDEX project_file_release_unique_idx ON browsable_file (project_accession, filename, eva_release);

CREATE INDEX ix_browsable_file_filename ON browsable_file (filename);

CREATE TABLE custom_assembly (
	assembly_set_id INTEGER NOT NULL,
	assembly_location VARCHAR(250) NOT NULL,
	assembly_file_name VARCHAR(250) NOT NULL,
	PRIMARY KEY (assembly_location, assembly_file_name),
	UNIQUE (assembly_set_id),
	FOREIGN KEY(assembly_set_id) REFERENCES assembly_set (assembly_set_id)
);

CREATE TABLE analysis_attribute (
	analysis_accession VARCHAR(45) NOT NULL,
	value VARCHAR(250) NOT NULL,
	PRIMARY KEY (analysis_accession),
	FOREIGN KEY(analysis_accession) REFERENCES analysis (analysis_accession)
);

CREATE INDEX ix_analysis_attribute_analysis_accession ON analysis_attribute (analysis_accession);

COMMENT ON TABLE analysis_attribute IS 'Extensible store of attributes for ANALYSIS';

CREATE TABLE analysis_experiment (
	anaysis_accession VARCHAR(45) NOT NULL,
	experiment_accession VARCHAR(45) NOT NULL,
	PRIMARY KEY (anaysis_accession, experiment_accession),
	FOREIGN KEY(anaysis_accession) REFERENCES analysis (analysis_accession)
);

CREATE INDEX ix_analysis_experiment_anaysis_accession ON analysis_experiment (anaysis_accession);

COMMENT ON TABLE analysis_experiment IS 'Links ANALYSIS to ENA EXPERIMENT';

CREATE TABLE analysis_experiment_type (
	analysis_accession VARCHAR(45) NOT NULL,
	experiment_type_id INTEGER NOT NULL,
	PRIMARY KEY (analysis_accession, experiment_type_id),
	FOREIGN KEY(analysis_accession) REFERENCES analysis (analysis_accession),
	FOREIGN KEY(experiment_type_id) REFERENCES experiment_type (experiment_type_id) MATCH FULL
);

CREATE INDEX ix_analysis_experiment_type_analysis_accession ON analysis_experiment_type (analysis_accession);

CREATE INDEX ix_analysis_experiment_type_experiment_type_id ON analysis_experiment_type (experiment_type_id);

COMMENT ON TABLE analysis_experiment_type IS 'ANALYSIS to EXPERIMENT_TYPE linker table';

CREATE TABLE analysis_file (
	analysis_accession VARCHAR(45) NOT NULL,
	file_id INTEGER NOT NULL,
	PRIMARY KEY (analysis_accession, file_id),
	FOREIGN KEY(analysis_accession) REFERENCES analysis (analysis_accession),
	FOREIGN KEY(file_id) REFERENCES file (file_id) MATCH FULL
);

CREATE INDEX ix_analysis_file_analysis_accession ON analysis_file (analysis_accession);

CREATE UNIQUE INDEX analfile_analfile_idx ON analysis_file (analysis_accession, file_id);

CREATE INDEX ix_analysis_file_file_id ON analysis_file (file_id);

COMMENT ON TABLE analysis_file IS 'Table determining which file is associated with which analys';

CREATE TABLE analysis_platform (
	analysis_accession VARCHAR(45) NOT NULL,
	platform_id INTEGER NOT NULL,
	PRIMARY KEY (analysis_accession, platform_id),
	FOREIGN KEY(analysis_accession) REFERENCES analysis (analysis_accession),
	FOREIGN KEY(platform_id) REFERENCES platform (platform_id) MATCH FULL
);

CREATE INDEX ix_analysis_platform_platform_id ON analysis_platform (platform_id);

CREATE INDEX ix_analysis_platform_analysis_accession ON analysis_platform (analysis_accession);

COMMENT ON TABLE analysis_platform IS 'ANALYSIS to PLATFORM linker table';

CREATE TABLE analysis_sequence (
	analysis_accession VARCHAR(45) NOT NULL,
	sequence_id INTEGER NOT NULL,
	PRIMARY KEY (analysis_accession, sequence_id),
	FOREIGN KEY(analysis_accession) REFERENCES analysis (analysis_accession),
	FOREIGN KEY(sequence_id) REFERENCES eva_referenced_sequence (sequence_id) MATCH FULL
);

CREATE INDEX ix_analysis_sequence_sequence_id ON analysis_sequence (sequence_id);

CREATE INDEX ix_analysis_sequence_analysis_accession ON analysis_sequence (analysis_accession);

COMMENT ON TABLE analysis_sequence IS 'Links an analysis to a sequence(s)';

CREATE TABLE analysis_submission (
	analysis_accession VARCHAR(45) NOT NULL,
	submission_id INTEGER NOT NULL,
	PRIMARY KEY (analysis_accession, submission_id),
	FOREIGN KEY(analysis_accession) REFERENCES analysis (analysis_accession),
	FOREIGN KEY(submission_id) REFERENCES submission (submission_id) MATCH FULL
);

CREATE INDEX ix_analysis_submission_submission_id ON analysis_submission (submission_id);

CREATE INDEX ix_analysis_submission_analysis_accession ON analysis_submission (analysis_accession);

COMMENT ON TABLE analysis_submission IS 'Links Analysis with the associated submission(s)';

CREATE TABLE project_analysis (
	project_accession VARCHAR(45) NOT NULL,
	analysis_accession VARCHAR(45) NOT NULL,
	PRIMARY KEY (project_accession, analysis_accession),
	FOREIGN KEY(project_accession) REFERENCES project (project_accession),
	FOREIGN KEY(analysis_accession) REFERENCES analysis (analysis_accession)
);

CREATE UNIQUE INDEX projanal_analproj_idx ON project_analysis (project_accession, analysis_accession);

CREATE INDEX ix_project_analysis_analysis_accession ON project_analysis (analysis_accession);

CREATE INDEX ix_project_analysis_project_accession ON project_analysis (project_accession);

COMMENT ON TABLE project_analysis IS 'Table assigning an ENA Analysis object to a project';

CREATE OR REPLACE VIEW project_children_taxonomy AS
SELECT y.project_accession,
    string_agg(DISTINCT y.child_project::text, ', '::text) AS child_projects,
    string_agg(DISTINCT y.tax_id::text, ', '::text) AS taxonomy_ids,
    string_agg(DISTINCT y.common_name, ', '::text) AS taxonomy_common_names,
    string_agg(DISTINCT y.sci_name::text, ', '::text) AS taxonomy_scientific_names
   FROM ( SELECT x.eva_ticket,
            x.project_accession,
            x.child_project,
            x.tax_id,
            upper(substr(COALESCE(taxonomy.eva_name, taxonomy.common_name)::text, 1, 1)) || substr(COALESCE(taxonomy.eva_name, taxonomy.common_name)::text, 2, length(COALESCE(taxonomy.eva_name, taxonomy.common_name)::text) - 1) AS common_name,
            taxonomy.scientific_name AS sci_name
           FROM ( SELECT z.eva_ticket,
                    z.project_accession,
                    COALESCE(z.child_2, z.child1) AS child_project,
                    COALESCE(z.taxonomy_id, COALESCE(z.tax_id_child1, z.tax_id_child2)) AS tax_id
                   FROM ( SELECT 'EVA-'::text || eva_submission.eva_submission_id AS eva_ticket,
                            ps.project_accession,
                            pt.taxonomy_id,
                            cp.child AS child1,
                            cp.child_tax_id AS tax_id_child1,
                            cp1.child AS child_2,
                            cp1.child_tax_id AS tax_id_child2
                           FROM eva_submission
                             LEFT JOIN project_eva_submission ps(project_accession, eva_submission_id, eload_id, old_eva_submission_id) USING (eva_submission_id)
                             LEFT JOIN project_taxonomy pt USING (project_accession)
                             LEFT JOIN ( SELECT p.project_accession,
                                    p.type,
                                    lp.project_accession AS child,
                                    pt_1.taxonomy_id AS child_tax_id
                                   FROM project p
                                     JOIN linked_project lp ON lp.linked_project_accession::text = p.project_accession::text
                                     LEFT JOIN project_taxonomy pt_1 ON lp.project_accession::text = pt_1.project_accession::text
                                  WHERE p.type::text = 'Umbrella'::text) cp(project_accession_1, type, child, child_tax_id) ON ps.project_accession::text = cp.project_accession_1::text
                             LEFT JOIN ( SELECT p.project_accession,
                                    p.type,
                                    lp.project_accession AS child,
                                    pt_1.taxonomy_id AS child_tax_id
                                   FROM project p
                                     JOIN linked_project lp ON lp.linked_project_accession::text = p.project_accession::text
                                     LEFT JOIN project_taxonomy pt_1 ON lp.project_accession::text = pt_1.project_accession::text
                                  WHERE p.type::text = 'Umbrella'::text AND NOT (lp.project_accession::text IN ( SELECT linked_project.linked_project_accession
   FROM linked_project))) cp1(project_accession_1, type, child, child_tax_id) ON cp.child::text = cp1.project_accession_1::text) z) x
             JOIN taxonomy ON x.tax_id = taxonomy.taxonomy_id) y
  WHERE y.project_accession IS NOT NULL
  GROUP BY y.project_accession;

CREATE OR REPLACE VIEW project_experiment AS
SELECT de.project_accession,
    string_agg(de.experiment_type::text, ', '::text) AS experiment_type,
    string_agg(de.display_type::text, ', '::text) AS display_type,
    string_agg(de.display_type::text, ', '::text) AS experiment_type_abbreviation
   FROM ( SELECT DISTINCT pe1.project_accession,
            pe1.experiment_type,
            pe1.display_type
           FROM ( SELECT DISTINCT project_analysis.project_accession,
                    display_experiment_type.experiment_type,
                    display_experiment_type.display_type
                   FROM project_analysis
                     JOIN analysis USING (analysis_accession)
                     JOIN analysis_experiment_type USING (analysis_accession)
                     JOIN experiment_type USING (experiment_type_id)
                     JOIN display_experiment_type USING (experiment_type)
                  WHERE analysis.hidden_in_eva <> 1
                UNION
                 SELECT DISTINCT linked_project.linked_project_accession,
                    display_experiment_type.experiment_type,
                    display_experiment_type.display_type
                   FROM linked_project
                     JOIN project_analysis USING (project_accession)
                     JOIN analysis USING (analysis_accession)
                     JOIN analysis_experiment_type USING (analysis_accession)
                     JOIN experiment_type USING (experiment_type_id)
                     JOIN display_experiment_type USING (experiment_type)
                  WHERE analysis.hidden_in_eva <> 1 AND linked_project.link_live_for_eva IS TRUE) pe1
          ORDER BY pe1.display_type DESC) de
  GROUP BY de.project_accession;

CREATE OR REPLACE VIEW project_publication AS
SELECT project_dbxref.project_accession,
    dbxref.db,
    dbxref.id
   FROM project_dbxref
     JOIN dbxref USING (dbxref_id)
  WHERE dbxref.db::text ~~* 'PubMed'::text OR dbxref.db::text ~~* 'doi'::text;

CREATE OR REPLACE VIEW project_reference AS
SELECT DISTINCT a.project_accession,
    a.reference_accession,
    a.reference_name
   FROM ( SELECT pa.project_accession,
            analysis.vcf_reference_accession AS reference_accession,
            analysis.vcf_reference AS reference_name
           FROM linked_project lp
             JOIN project_analysis pa ON lp.linked_project_accession::text = pa.project_accession::text
             JOIN analysis USING (analysis_accession)
          WHERE analysis.hidden_in_eva <> 1
        UNION
         SELECT lp.linked_project_accession,
            analysis.vcf_reference_accession AS reference_accession,
            analysis.vcf_reference AS reference_name
           FROM linked_project lp
             JOIN project_analysis pa ON lp.project_accession::text = pa.project_accession::text
             JOIN analysis USING (analysis_accession)
          WHERE analysis.hidden_in_eva <> 1
        UNION
         SELECT pa.project_accession,
            analysis.vcf_reference_accession AS reference_accession,
            analysis.vcf_reference AS reference_name
           FROM analysis
             JOIN project_analysis pa USING (analysis_accession)
          WHERE analysis.hidden_in_eva <> 1) a;

CREATE OR REPLACE VIEW project_platform AS
SELECT DISTINCT pp.project_accession,
    pp.platform
   FROM ( SELECT DISTINCT project_analysis.project_accession,
            platform.platform
           FROM analysis
             JOIN project_analysis USING (analysis_accession)
             JOIN analysis_platform USING (analysis_accession)
             JOIN platform USING (platform_id)
             JOIN project USING (project_accession)
          WHERE analysis.hidden_in_eva <> 1
        UNION
         SELECT DISTINCT linked_project.linked_project_accession,
            platform.platform
           FROM analysis
             JOIN project_analysis USING (analysis_accession)
             JOIN linked_project USING (project_accession)
             JOIN analysis_platform USING (analysis_accession)
             JOIN platform USING (platform_id)
             JOIN project USING (project_accession)
          WHERE analysis.hidden_in_eva <> 1 AND linked_project.link_live_for_eva IS TRUE) pp;

CREATE MATERIALIZED VIEW study_browser AS
SELECT DISTINCT project.project_accession,
    project.eva_study_accession AS study_id,
    project.title AS project_title,
    COALESCE(project.eva_description, project.description) AS description,
    COALESCE(project_children_taxonomy.taxonomy_ids, '-'::text) AS tax_id,
    COALESCE(project_children_taxonomy.taxonomy_common_names, '-'::text) AS common_name,
    COALESCE(project_children_taxonomy.taxonomy_scientific_names, '-'::text) AS scientific_name,
    COALESCE(project.source_type, '-'::character varying) AS source_type,
    COALESCE(project.study_type, '-'::character varying) AS study_type,
    COALESCE(project_counts.etl_count, project_counts.estimate_count) AS variant_count,
    project_samples_temp1.sample_count AS samples,
    COALESCE(project.eva_center_name, project.center_name) AS center,
    COALESCE(project.scope, '-'::character varying) AS scope,
    COALESCE(project.material, '-'::character varying) AS material,
    COALESCE(c.ids, '-'::text) AS publications,
    COALESCE(project_children_taxonomy.child_projects, '-'::text) AS associated_projects,
    COALESCE(initcap(project_experiment.experiment_type), '-'::text) AS experiment_type,
    COALESCE(project_experiment.experiment_type_abbreviation, '-'::text) AS experiment_type_abbreviation,
    COALESCE(a.v_ref, '-'::text) AS assembly_accession,
    COALESCE(b.v_ref, '-'::text) AS assembly_name,
    COALESCE(d.platform, '-'::text) AS platform,
    COALESCE(r.resource, '-'::text::character varying) AS resource,
    COALESCE(browsable_table.browsable, false) AS browsable
   FROM project
     LEFT JOIN project_counts USING (project_accession)
     LEFT JOIN project_children_taxonomy USING (project_accession)
     LEFT JOIN project_samples_temp1 USING (project_accession)
     LEFT JOIN project_eva_submission project_eva_submission(project_accession, eva_submission_id, eload_id, old_eva_submission_id) USING (project_accession)
     LEFT JOIN project_experiment USING (project_accession)
     LEFT JOIN ( SELECT project_publication.project_accession,
            string_agg((project_publication.db::text || ':'::text) || project_publication.id::text, ', '::text) AS ids
           FROM project_publication
          GROUP BY project_publication.project_accession) c(project_accession_1, ids) ON c.project_accession_1::text = project.project_accession::text
     LEFT JOIN ( SELECT project_reference.project_accession,
            string_agg(project_reference.reference_accession::text, ', '::text) AS v_ref
           FROM project_reference
          GROUP BY project_reference.project_accession) a(project_accession_1, v_ref) ON a.project_accession_1::text = project.project_accession::text
     LEFT JOIN ( SELECT project_reference.project_accession,
            string_agg(project_reference.reference_name::text, ', '::text) AS v_ref
           FROM project_reference
          GROUP BY project_reference.project_accession) b(project_accession_1, v_ref) ON b.project_accession_1::text = project.project_accession::text
     LEFT JOIN ( SELECT project_platform.project_accession,
            string_agg(project_platform.platform::text, ', '::text) AS platform
           FROM project_platform
          GROUP BY project_platform.project_accession) d(project_accession_1, platform) ON d.project_accession_1::text = project.project_accession::text
     JOIN eva_submission USING (eva_submission_id)
     LEFT JOIN project_resource r USING (project_accession)
     LEFT JOIN ( SELECT browsable_file.project_accession,
            bool_or(browsable_file.loaded) AS browsable
           FROM browsable_file
          GROUP BY browsable_file.project_accession) browsable_table(project_accession_browsable, browsable) ON browsable_table.project_accession_browsable::text = project.project_accession::text
  WHERE (project.hold_date <= now()::date OR project.hold_date IS NULL) AND eva_submission.eva_submission_status_id >= 6 AND project.ena_status = 4 AND project.eva_status = 1
  ORDER BY project.project_accession
WITH DATA;
