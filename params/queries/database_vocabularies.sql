-- Insert unique annotation categories.
INSERT
    OR IGNORE INTO annotation_categories (category_label, label, description)
VALUES (
        'MOL',
        'Molecule names',
        'The MOL entity covers molecular compounds, including simple molecules, ions, nucleic acids, proteins, lipids, sugars, polymers, and complexes. MOL entities should be uniquely identifiable.'
    ),
    (
        'SOFTNAME',
        'Software names',
        'The SOFTNAME entity refers to the name of any software used for molecular simulation, visualization, or analysis. It includes packages for molecular dynamics, modeling, trajectory processing, and any other computational tasks relevant to the simulation workflow.'
    ),
    (
        'SOFTVERS',
        'Software versions',
        'The SOFTVERS entity refers to the version identifier of any software used in the simulation process. It includes version numbers, release tags, or labels, regardless of formatting (e.g., numeric, date-based, semantic).'
    ),
    (
        'FFM',
        'Forcefield or model',
        'The FFM entity refers to any force field or molecular model used to describe the interactions between particles in a simulation. This includes all classical all-atom force fields, coarse-grained models, solvent models, and water models. Both the name and version of the force field/model are relevant and should be annotated when available.'
    ),
    (
        'STIME',
        'Simulation time',
        'The STIME entity refers to the duration for which a production molecular dynamics simulation is run.'
    ),
    (
        'STEMP',
        'Simulation temperature',
        'The STEMP entity refers to the thermal conditions under which a simulation is conducted. It includes any explicitly stated temperature values, with or without units.'
    );
-- Insert unique annotation provenances.
INSERT
    OR IGNORE INTO annotation_provenances (provenance_label, comment)
VALUES (
        'Manually_annotated',
        'This annotation was manually curated by a human annotator.'
    ),
    (
        'Provided_by_database',
        'This annotation was provided by the original database or data source.'
    ),
    (
        'Extracted_automatically',
        'This annotation was extracted automatically by Artificial Intelligence.'
    );
-- Insert reference molecule types
INSERT
    OR IGNORE INTO molecule_types (molecule_type_label, description)
VALUES (
        'Protein',
        'proteins, enzymes, receptors, antibodies, peptides (including lipopeptides), protein complexes or domains, viral proteins and capsids, amino acid sequences (e.g. RKIRRKFKK) or repeated motifs (e.g. (GVPGV)7)'
    ),
    (
        'Lipid',
        'lipids, fatty acids, phospholipids, sterols, lipid acronyms (POPC)'
    ),
    (
        'Small molecule',
        'drugs, ligands, inhibitors, solvents, organic compounds'
    ),
    (
        'Ion',
        'ions and salts (Na+, CaCl2, ammonium salts)'
    ),
    (
        'Material, polymer',
        'polymers, copolymers, surfaces, crystals, zeolites, nanomaterials, hydrates'
    ),
    (
        'Carbohydrate',
        'sugars, mono/oligo/polysaccharides, glycans'
    ),
    (
        'Nucleic acid',
        'DNA, RNA, oligonucleotides, G-quadruplexes, aptamers, nucleotide sequences (e.g. 5''-GGTTGG-3'') or repeated motifs (e.g. [UG]12)'
    ),
    (
        'Gas, aerosol',
        'gases and aerosols (air, atmospheric aerosols)'
    ),
    (
        'PDB_ID',
        'The PDB_ID refers to the identifier of a structure in the Protein Data Bank (e.g., 1K79) used in or related to the simulation.'
    ),
    (
        'Undefined',
        'not a molecule, or not enough information'
    );
