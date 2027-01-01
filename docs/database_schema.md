```mermaid
erDiagram
    annotation_categories {
        varchar category_label
        varchar label
        varchar description
    }
    annotation_provenances {
        varchar provenance_label
        varchar comment
    }
    annotations {
        integer annotation_id
        integer dataset_id
        integer publication_id
        integer file_id
        varchar annotation_value
        varchar category_label
        varchar provenance_label
        double quality_score
        varchar comment
    }
    authors_publications_link {
        integer person_id
        integer publication_id
    }
    data_sources {
        varchar data_source_label
        varchar url
        varchar citation
        varchar comment
    }
    databases {
        varchar database_label
        varchar url
        varchar comment
    }
    datasets {
        integer dataset_id
        varchar data_source_label
        varchar id_in_data_source
        varchar url_in_data_source
        varchar project_label
        varchar id_in_project
        varchar url_in_project
        varchar doi
        varchar date_created
        varchar date_last_updated
        varchar date_last_fetched
        integer file_number
        integer download_number
        integer view_number
        varchar license
        varchar title
        varchar description
        varchar keywords
    }
    datasets_authors_link {
        integer dataset_id
        integer person_id
    }
    datasets_publications_link {
        integer dataset_id
        integer publication_id
    }
    file_types {
        varchar file_type_label
        varchar comment
    }
    files {
        integer file_id
        integer dataset_id
        varchar name
        varchar file_type_label
        double size_in_bytes
        varchar size_human_readable
        varchar md5
        varchar url
        boolean is_from_zip_file
        integer parent_zip_file_id
    }
    molecule_types {
        varchar molecule_type_label
        varchar description
    }
    molecules {
        integer molecule_id
        varchar name
        varchar formula
        varchar sequence
        varchar organism
        varchar molecule_type_label
        integer annotation_id
    }
    molecules_external_databases {
        integer molecule_id
        varchar database_label
        varchar id_in_external_database
        varchar url_in_external_database
    }
    persons {
        integer person_id
        varchar full_name
        varchar orcid
        varchar first_name
        varchar last_name
        varchar affiliation
    }
    projects {
        varchar project_label
        varchar url
        varchar comment
        varchar citation
    }
    publications {
        integer publication_id
        varchar data_source_label
        varchar id_in_data_source
        varchar url
        varchar doi
        varchar title
        varchar year
        varchar abstract
        varchar journal
        varchar keywords
        varchar[] external_links
    }
    annotation_categories ||--o{ annotations : "category_label"
    annotation_provenances ||--o{ annotations : "provenance_label"
    annotations ||--o{ molecules : "annotation_id"
    data_sources ||--o{ datasets : "data_source_label"
    data_sources ||--o{ publications : "data_source_label"
    databases ||--o{ molecules_external_databases : "database_label"
    datasets |o--o{ annotations : "dataset_id"
    datasets ||--o{ datasets_authors_link : "dataset_id"
    datasets ||--o{ datasets_publications_link : "dataset_id"
    datasets ||--o{ files : "dataset_id"
    file_types ||--o{ files : "file_type_label"
    files |o--o{ annotations : "file_id"
    files |o--o{ files : "parent_zip_file_id"
    molecule_types |o--o{ molecules : "molecule_type_label"
    molecules ||--o{ molecules_external_databases : "molecule_id"
    persons ||--o{ authors_publications_link : "person_id"
    persons ||--o{ datasets_authors_link : "person_id"
    projects |o--o{ datasets : "project_label"
    publications |o--o{ annotations : "publication_id"
    publications ||--o{ authors_publications_link : "publication_id"
    publications ||--o{ datasets_publications_link : "publication_id"
```
