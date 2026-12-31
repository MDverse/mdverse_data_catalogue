"""Scraper for molecular dynamics papers via Europe PMC."""

import html
import re
import sys
from collections.abc import Generator
from datetime import datetime, timedelta
from pathlib import Path

import click
import loguru
import pandas as pd
from bs4 import BeautifulSoup
from pydantic import ValidationError

from mdverse.core.logger import create_logger
from mdverse.models.enums import PublicationSourceName
from mdverse.models.person import Person
from mdverse.models.publication import PublicationMetadata
from mdverse.models.scraper import ScraperContext
from mdverse.scrapers.toolbox import make_http_get_request_with_retries

EUROPE_PMC_SEARCH_URL = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
# Retrieve all MD papers, even without available full text.
EUROPE_PMC_SEARCH_QUERY = '"molecular dynamics"'


def parse_authors(authors_data: list[dict]) -> list[Person]:
    """Parse raw author dictionaries into structured Person instances.

    Returns
    -------
        list[Person]: Validated Person models.
    """
    parsed_authors = []
    for author in authors_data:
        # Keep the author identifier only when it is an ORCID.
        orcid = None
        author_id = author.get("authorId") or {}
        if author_id.get("type") == "ORCID":
            orcid = author_id.get("value")
        # Keep the first affiliation listed for the author, if any.
        affiliation = None
        affiliation_details = author.get("authorAffiliationDetailsList") or {}
        affiliations = affiliation_details.get("authorAffiliation") or []
        if affiliations:
            affiliation = affiliations[0].get("affiliation")
        # Create a Person instance with the parsed data.
        parsed_authors.append(
            Person(
                first_name=author.get("firstName"),
                last_name=author.get("lastName"),
                full_name=author.get("fullName"),
                orcid=orcid,
                affiliation=affiliation,
            )
        )
    return parsed_authors


def html_to_plain_text(raw_text: str | None) -> str | None:
    r"""Convert a text containing HTML into plain text.

    Parameters
    ----------
    raw_text : str | None
        Text that may contain HTML tags and entities.

    Returns
    -------
    str | None
        Plain text, or None if the input is empty or not a string.

    Examples
    --------
    >>> html_to_plain_text("Na&amp;K channel at pH &lt; 7")
    'Na&K channel at pH < 7'
    >>> html_to_plain_text("<i>ab initio</i>  molecular\n dynamics")
    'ab initio molecular dynamics'
    >>> html_to_plain_text("PO&lt;sub&gt;4&lt;/sub&gt; ions")
    'PO4 ions'
    >>> html_to_plain_text("Cancer.<h4>Methodology</h4>We ran MD.")
    'Cancer.\nMethodology\nWe ran MD.'
    """
    if not raw_text or not isinstance(raw_text, str):
        return None
    # Decode HTML special characters, Exemples:
    # - "Na&amp;K channel"            -> "Na&K channel"
    # - "pH &lt; 7 and T &gt; 300 K"  -> "pH < 7 and T > 300 K"
    # - "Ca&#x0002b; ions&#x003b"    -> "Ca+ ions"
    decoded_text = html.unescape(raw_text)
    # Collapse multiple spaces, newlines and non-breaking spaces (\xa0)
    single_spaced_text = re.sub(r"\s+", " ", decoded_text)
    # Replace block tags by a newline so words around them are not glued together
    # - "<h4>Abstract</h4>Inflammation is..."
    # - before: "AbstractInflammation is..."
    # - after:  "Abstract\nInflammation is..."
    # These are the only block tags found in Europe PMC titles and abstracts.
    lined_text = single_spaced_text
    for block_tag in ["<h4>", "</h4>", "<p>", "</p>", "<title>", "</title>"]:
        lined_text = lined_text.replace(block_tag, "\n")
    # Strip remaining inline tags and keep text content
    plain_text = BeautifulSoup(lined_text, "html.parser").get_text(separator="")
    # Remove leading and trailing whitespace
    # - "\nAbstract\nInflammation is bad. \nMethods\n\nWe ran MD.\n"
    # - "Abstract\nInflammation is bad. \nMethods\n\nWe ran MD."
    return plain_text.strip() or None


def paginate_europe_pmc(
    *,
    logger: "loguru.Logger" = loguru.logger,
) -> Generator[list[dict]]:
    """Stream search results continuously via Europe PMC cursor pagination.

    Yields
    ------
        list[dict]: Page chunk of metadata records.
    """
    # Initialize cursor and total count for pagination.
    # "*" is the initial cursor mark for the first page.
    cursor = "*"
    total = 0
    # Execute paginated requests continuously until the cursor signifies the last page.
    while True:
        response = make_http_get_request_with_retries(
            url=EUROPE_PMC_SEARCH_URL,
            params={
                "query": EUROPE_PMC_SEARCH_QUERY,
                "format": "json",
                # Small pages to avoid overloading the Europe PMC server.
                "pageSize": 50,
                "resultType": "core",
                "cursorMark": cursor,
            },
            timeout=60,
            delay_before_request=1,
            # More attempts to survive temporary server errors (503).
            max_attempts=10,
            logger=logger,
        )
        # Response is None when all attempts failed.
        if response is None:
            logger.error(f"Europe PMC API not responding, stopped after {total}.")
            break
        data = response.json()
        results = data.get("resultList", {}).get("result", [])
        if not results:
            logger.warning("No results returned from Europe PMC API.")
            break
        yield results
        # Update counters and stop at the last page.
        total += len(results)
        next_cursor = data.get("nextCursorMark")
        if next_cursor == cursor:
            logger.info(f"Reached last page: {total} records processed.")
            break
        cursor = next_cursor


def extract_external_links(soup: BeautifulSoup) -> list[str]:
    """Extract and deduplicate all HTTP and HTTPS URLs from XML tags and body text.

    Parameters
    ----------
    soup : BeautifulSoup
        Parsed XML article, shared with the Methods extraction to parse once.

    Returns
    -------
        list[str]: Unique external links found in the publication.
    """
    # Extract all HTTP and HTTPS URLs:
    # - \s  : stops at whitespace (spaces, tabs, newlines)
    # - < > : stops at XML/HTML tags and angle brackets
    # - ' " : stops at single and double quotes
    # - ( ) : stops at enclosing parentheses
    raw_urls = re.findall(
        r"https?://[^\s><'\"()]+", soup.get_text(), flags=re.IGNORECASE
    )
    # Clean and deduplicate URLs.
    cleaned_urls = set()
    cleaned_urls.update(url.rstrip(".,;()[]") for url in raw_urls if url)
    return list(cleaned_urls)


def parse_pmc_record(
    raw_metadata: dict,
    logger: "loguru.Logger" = loguru.logger,
) -> PublicationMetadata | None:
    """Parse a raw Europe PMC record into a publication model.

    Returns
    -------
        PublicationMetadata | None: Validated paper record or None.
    """
    doi_val = raw_metadata.get("doi")
    title_val = raw_metadata.get("title")
    # PMCID exists only for articles in PMC, fall back to the Europe PMC id.
    pmcid = raw_metadata.get("pmcid")
    publication_id = pmcid or raw_metadata.get("id")
    # Abort parsing if any mandatory bibliographic identifier is missing.
    if not doi_val or not title_val or not publication_id:
        return None
    # Clean and normalize the title, abstract, and DOI.
    clean_title = html_to_plain_text(title_val)
    clean_abstract = html_to_plain_text(raw_metadata.get("abstractText"))
    clean_doi = str(doi_val).strip().lower()
    # Parse author metadata.
    parsed_authors = parse_authors(
        raw_metadata.get("authorList", {}).get("author", []) or []
    )
    # Filter out empty or null keywords from the raw list.
    raw_keywords = raw_metadata.get("keywordList", {}).get("keyword", [])
    clean_keywords = list(filter(None, raw_keywords))
    # Keep only PubMed publication types (e.g., 'Journal Article', 'Review'),
    # always provided, and drop JATS types from PMC (e.g., 'research-article'),
    # written in lower case.
    raw_pub_types = raw_metadata.get("pubTypeList", {}).get("pubType", [])
    pubmed_types = [pub_type for pub_type in raw_pub_types if pub_type[:1].isupper()]
    # Instantiate the Pydantic PublicationMetadata model.
    try:
        return PublicationMetadata(
            doi=clean_doi,
            publication_source_name=PublicationSourceName.EUROPE_PMC,
            publication_id_in_source=publication_id,
            url=f"https://doi.org/{clean_doi}",
            title=clean_title,
            authors=parsed_authors,
            year=str(raw_metadata.get("pubYear", "")),
            abstract=clean_abstract,
            journal_name=raw_metadata.get("journalInfo", {})
            .get("journal", {})
            .get("title"),
            type_of_publication=pubmed_types,
            is_open_access=raw_metadata.get("isOpenAccess") == "Y",
            # Full text is retrievable for open-access articles with a PMCID
            # (needed by the fullTextXML endpoint, preprints have none).
            is_full_text_available=(
                raw_metadata.get("isOpenAccess") == "Y" and bool(pmcid)
            ),
            keywords=clean_keywords,
            license=raw_metadata.get("license"),
        )
    except ValidationError as error:
        logger.error(f"[PMC] Schema error ({clean_doi}): {error}.")
        return None


def export_papers_to_parquet(
    papers: list[PublicationMetadata],
    filepath: Path,
    logger: "loguru.Logger" = loguru.logger,
) -> None:
    """Export scraped publication records to a Parquet file."""
    # Transform Pydantic models to a dataframe.
    # Full-text fields (materials_and_methods, external_links) are filled by
    # the extraction script: exclude these unset fields to avoid empty columns.
    dataframe = pd.DataFrame([paper.model_dump(exclude_unset=True) for paper in papers])
    # Save to parquet, ensuring the directory exists.
    filepath.parent.mkdir(parents=True, exist_ok=True)
    dataframe.to_parquet(filepath, index=False)
    logger.success(f"Saved {len(papers)} papers to {filepath}.")


def scrape_europe_pmc(
    *,
    nb_test: int | None,
    logger: "loguru.Logger" = loguru.logger,
) -> list[PublicationMetadata]:
    """Iterate over Europe PMC stream pages and collect papers.

    Parameters
    ----------
    nb_test : int | None
        Maximum number of papers to scrape (debug mode). None means no limit.
    logger : loguru.Logger
        Logger instance.

    Returns
    -------
    list[PublicationMetadata]
        Validated papers, without duplicated DOIs.
    """
    papers = []
    # DOIs already collected, used to skip duplicates.
    seen_dois = set()
    # Walk through the endless results generator and parse items individually.
    for page_results in paginate_europe_pmc(logger=logger):
        for raw_metadata in page_results:
            if nb_test and len(papers) >= nb_test:
                return papers
            paper = parse_pmc_record(raw_metadata, logger)
            # Keep validated papers not already collected.
            if paper and paper.doi not in seen_dois:
                seen_dois.add(paper.doi)
                papers.append(paper)
                logger.info(f"[PMC] Scraped #{len(papers)} ({paper.doi})")
    return papers


@click.command(
    help="Scraper for MD papers via Europe PMC.",
    epilog="Happy scraping!",
)
@click.option(
    "--debug",
    "is_in_debug_mode",
    is_flag=True,
    default=False,
    help="Enable debug mode.",
)
@click.option(
    "--output-dir",
    "output_dir_path",
    type=click.Path(exists=True, file_okay=False, dir_okay=True, path_type=Path),
    required=True,
    help="Output directory path to save results.",
)
def main(
    output_dir_path: Path,
    *,
    is_in_debug_mode: bool = False,
) -> None:
    """Scrape paper metadata from Europe PMC API."""
    # Create scraper context.
    scraper = ScraperContext(
        data_source_name=PublicationSourceName.EUROPE_PMC,
        output_dir_path=output_dir_path,
        is_in_debug_mode=is_in_debug_mode,
    )
    logger = create_logger(logpath=scraper.log_file_path, level="INFO")
    # Log script name and doctring.
    logger.info(__file__)
    logger.info(__doc__)
    nb_test = None
    if scraper.is_in_debug_mode:
        nb_test = 10
        logger.warning("Debug mode is ON.")
        logger.warning(f"Limiting number of publications to {nb_test}.")
    # Scrape all pages, then save the papers once.
    papers = scrape_europe_pmc(nb_test=nb_test, logger=logger)
    if not papers:
        logger.error(f"No papers scraped from {scraper.data_source_name}.")
        logger.error("Exiting.")
        sys.exit(1)
    export_papers_to_parquet(papers, scraper.publications_parquet_file_path, logger)
    # Print elapsed time.
    elapsed_time = int((datetime.now() - scraper.start_time).total_seconds())
    logger.success(
        f"Scraped {scraper.data_source_name} in: {timedelta(seconds=elapsed_time)} 🎉"
    )
    # Print where log file is saved.
    logger.info(f"Saved log file in: {scraper.log_file_path}")
    if scraper.is_in_debug_mode:
        logger.warning("---Debug mode was ON---")


if __name__ == "__main__":
    main()
