"""Tests for the GPCRmd scraper."""

import httpx
import pytest

from mdverse.models.utils import normalize_datasets_metadata
from mdverse.scrapers.gpcrmd import (
    extract_datasets_and_files_metadata,
    extract_pdb_id,
    extract_protein_from_api,
    fetch_all_datasets_html_pages,
    retrieve_optional_text_field,
)
from mdverse.scrapers.network import create_httpx_client

# Dataset with a "Description" field.
DATASET_191 = {
    "dyn_id": 191,
    "url": "https://www.gpcrmd.org/dynadb/dynamics/id/191/",
    "modelname": "Smoothened homolog (apoform)",
    "protname": "Smoothened homolog",
}
DESCRIPTION_191 = "Classical unbiased (NVT ensemble) sodium allosteric binding assay."
# Excerpt of the text extracted from the dataset page.
HTML_CONTENT_191 = [
    "Name: Smoothened homolog (apoform)",
    "PDB id: 5L7I.Z",
    "Activation state: Inactive",
    f"Description: {DESCRIPTION_191}",
    "Submitted by: GPCRmd community",
    "System setup",
    "Solvent type: TIP3P",
]

# Dataset without any "Description" field.
DATASET_196 = {
    "dyn_id": 196,
    "url": "https://www.gpcrmd.org/dynadb/dynamics/id/196/",
    "modelname": "Human apo-frizzled4 receptor (apoform)",
    "protname": "Frizzled-4",
}
# Excerpt of the text extracted from the dataset page.
HTML_CONTENT_196 = [
    "Name: Human apo-frizzled4 receptor (apoform)",
    "PDB id: 6BD4",
    "Activation state: Inactive",
    "Submitted by: Schulte lab, Karolinska Institutet",
    "System setup",
    "Solvent type: TIP3P",
]

# Dataset without protein metadata in the API.
DATASET_202 = {
    "dyn_id": 202,
    "url": "https://www.gpcrmd.org/dynadb/dynamics/id/202/",
    "modelname": "inactive FZD6 bound to Smoothened agonist",
    "protname": None,
    "uniprot": None,
    "species": None,
    "pdb_namechain": "HOMO",
}
# Excerpt of the text extracted from the dataset page.
HTML_CONTENT_202 = [
    "Number of molecules:",
    "Water: 15897",
    "Frizzled-6: 1",
    "Total number of atoms: 77153",
]


@pytest.mark.parametrize(
    ("dataset", "html_content", "expected_description", "expected_authors"),
    [
        (DATASET_191, HTML_CONTENT_191, DESCRIPTION_191, ["GPCRmd community"]),
        (DATASET_196, HTML_CONTENT_196, None, ["Schulte lab"]),
        # Page without any field.
        (DATASET_196, [], None, []),
    ],
)
def test_extract_metadata_with_optional_html_fields(
    dataset: dict,
    html_content: list[str],
    expected_description: str | None,
    expected_authors: list[str],
) -> None:
    """Test that missing description or authors do not stop the extraction."""
    # The HTML content does not list any file, so no HTTP request is made.
    with httpx.Client() as client:
        datasets, files = extract_datasets_and_files_metadata(
            client, [dataset], [html_content]
        )
    assert files == []
    # Validate with the Pydantic model, as done in the scraper.
    normalized_datasets = normalize_datasets_metadata(datasets)
    assert len(normalized_datasets) == 1
    assert normalized_datasets[0].description == expected_description
    authors = [author.full_name for author in normalized_datasets[0].authors]
    assert authors == expected_authors


@pytest.mark.parametrize(
    ("dataset", "html_content", "expected_molecules"),
    [
        (DATASET_191, HTML_CONTENT_191, ["Smoothened homolog"]),
        # Protein name only available in the HTML page.
        (DATASET_202, HTML_CONTENT_202, ["Water", "Frizzled-6"]),
        # Protein name not available at all.
        (DATASET_202, [], []),
    ],
)
def test_extract_molecules_with_optional_protein_name(
    dataset: dict, html_content: list[str], expected_molecules: list[str]
) -> None:
    """Test that a missing protein name in the API does not stop the extraction."""
    # The HTML content does not list any file, so no HTTP request is made.
    with httpx.Client() as client:
        datasets, _ = extract_datasets_and_files_metadata(
            client, [dataset], [html_content]
        )
    normalized_datasets = normalize_datasets_metadata(datasets)
    assert len(normalized_datasets) == 1
    molecules = [mol.name for mol in normalized_datasets[0].simulation.molecules]
    assert molecules == expected_molecules


@pytest.mark.parametrize(
    ("pdb_namechain", "expected_pdb_id"),
    [
        ("6KPF", "6KPF"),
        ("10JB", "10JB"),
        ("6kpf", "6KPF"),
        # The chain name is removed.
        ("5L7I.Z", "5L7I"),
        # Placeholders found in GPCRmd.
        ("HOMO", None),
        ("Homo", None),
        ("ALPHA", None),
        ("AF3M", None),
        ("XXXX", None),
        ("NONE", None),
        # Invalid formats.
        ("6KPFA", None),
        ("6KPF.", None),
        ("", None),
        (None, None),
    ],
)
def test_extract_pdb_id(pdb_namechain: str | None, expected_pdb_id: str | None) -> None:
    """Test the validation of the PDB ID format."""
    assert extract_pdb_id(pdb_namechain) == expected_pdb_id


@pytest.mark.parametrize(
    ("pdb_namechain", "expected_urls"),
    [
        ("5L7I.Z", ["https://www.rcsb.org/structure/5L7I"]),
        ("HOMO", []),
    ],
)
def test_extract_protein_pdb_link(pdb_namechain: str, expected_urls: list[str]) -> None:
    """Test that PDB links are only created for valid PDB IDs."""
    dataset = {**DATASET_191, "pdb_namechain": pdb_namechain}
    protein = extract_protein_from_api(dataset, "191")[0]
    assert protein.name == "Smoothened homolog"
    assert [link.url for link in protein.external_identifiers] == expected_urls


@pytest.mark.network
@pytest.mark.parametrize(
    ("dataset", "expected_description"),
    [(DATASET_191, DESCRIPTION_191), (DATASET_196, None)],
    ids=["191", "196"],
)
def test_retrieve_description_from_dataset_page(
    dataset: dict, expected_description: str | None
) -> None:
    """Test the description retrieved from the live dataset page."""
    with create_httpx_client() as client:
        html_content = fetch_all_datasets_html_pages(client, [dataset])[0]
    # Make sure the page was fetched: a failure would also give no description.
    assert html_content is not None
    assert f"Name: {dataset['modelname']}" in html_content
    description = retrieve_optional_text_field(
        html_content, "Description", str(dataset["dyn_id"])
    )
    assert description == expected_description
