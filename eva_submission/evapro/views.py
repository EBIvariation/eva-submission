from sqlalchemy import BigInteger, Boolean, Column, DDL, Integer, MetaData, String, Table, Text, event


PROJECT_CHILDREN_TAXONOMY = """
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
"""

PROJECT_EXPERIMENT = """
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
"""

PROJECT_PUBLICATION = """
SELECT project_dbxref.project_accession,
    dbxref.db,
    dbxref.id
   FROM project_dbxref
     JOIN dbxref USING (dbxref_id)
  WHERE dbxref.db::text ~~* 'PubMed'::text OR dbxref.db::text ~~* 'doi'::text;
"""

PROJECT_REFERENCE = """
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
"""

PROJECT_PLATFORM = """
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
"""

VIEW_DEFINITIONS = {
    'project_children_taxonomy': PROJECT_CHILDREN_TAXONOMY,
    'project_experiment': PROJECT_EXPERIMENT,
    'project_publication': PROJECT_PUBLICATION,
    'project_reference': PROJECT_REFERENCE,
    'project_platform': PROJECT_PLATFORM,
}

STUDY_BROWSER = """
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
"""


def register_views(metadata):
    for name, query in VIEW_DEFINITIONS.items():
        event.listen(
            metadata,
            'after_create',
            DDL(
                'CREATE OR REPLACE VIEW %(name)s AS %(view_query)s',
                context={'name': name, 'view_query': query},
            ).execute_if(dialect='postgresql'),
        )

    event.listen(
        metadata,
        'after_create',
        DDL(
            'CREATE MATERIALIZED VIEW study_browser AS %(view_query)s',
            context={'view_query': STUDY_BROWSER},
        ).execute_if(dialect='postgresql'),
    )


t_study_browser = Table(
    'study_browser', MetaData(),
    Column('project_accession', String(45)),
    Column('study_id', BigInteger),
    Column('project_title', Text),
    Column('description', String),
    Column('tax_id', Text),
    Column('common_name', Text),
    Column('scientific_name', Text),
    Column('source_type', String),
    Column('study_type', String),
    Column('variant_count', BigInteger),
    Column('samples', Integer),
    Column('center', String),
    Column('scope', String),
    Column('material', String),
    Column('publications', Text),
    Column('associated_projects', Text),
    Column('experiment_type', Text),
    Column('experiment_type_abbreviation', Text),
    Column('assembly_accession', Text),
    Column('assembly_name', Text),
    Column('platform', Text),
    Column('resource', String),
    Column('browsable', Boolean)
)
