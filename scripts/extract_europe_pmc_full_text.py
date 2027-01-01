"""Download Europe PMC full-text XML and extract Materials and Methods and links."""

import re
from pathlib import Path

import click
import loguru
import pandas as pd
from bs4 import BeautifulSoup, ParserRejectedMarkup, Tag
from lxml import etree

from mdverse.core.logger import create_logger
from mdverse.scrapers.toolbox import make_http_get_request_with_retries

# Keywords searched in section titles.
# "method" also matches "Materials and Methods", "Methodology", etc.
METHODS_KEYWORDS = [
    "method",
    "experimental",
    "protocol",
    "simulation details",
    "computational details",
    "computational procedure",
]
# Keywords searched in subsection titles of the Methods sections.
# "MD" uses word boundaries to avoid matching words such as "cmd".
MD_KEYWORDS = [
    r"molecular dynamics",
    r"\bMD\b",
]


def get_article_xml(
    pmcid: str,
    xml_dir: Path,
    logger: "loguru.Logger" = loguru.logger,
) -> str | None:
    """Get the full-text XML of an article, downloading it only once.

    Parameters
    ----------
    pmcid : str
        PMCID of the article.
    xml_dir : Path
        Directory where XML files are saved, one file per article.
    logger : loguru.Logger
        Logger instance.

    Returns
    -------
    str | None
        The raw XML content, or None if the download failed.
    """
    xml_path = xml_dir / f"{pmcid}.xml"
    # Reuse the XML downloaded by a previous run: an interrupted run resumes,
    # and a new extraction does not download anything again.
    if xml_path.exists():
        return xml_path.read_text(encoding="utf-8")
    url = f"https://www.ebi.ac.uk/europepmc/webservices/rest/{pmcid}/fullTextXML"
    response = make_http_get_request_with_retries(
        url=url, timeout=60, delay_before_request=1, logger=logger
    )
    # Response is None when all attempts failed (HTTP errors are handled there).
    if response is None or response.status_code != 200:
        status_code = response.status_code if response else "no response"
        logger.error(f"[{pmcid}] XML download failed ({status_code}).")
        return None
    # Write to a temporary file then rename it, so an interruption while
    # writing never leaves a truncated XML file.
    temporary_path = xml_path.with_suffix(".xml.tmp")
    temporary_path.write_text(response.text, encoding="utf-8")
    temporary_path.replace(xml_path)
    return response.text


def get_section_title(section_tag: Tag) -> str:
    """Get the title of a section, without the titles of its subsections.

    Parameters
    ----------
    section_tag : Tag
        BeautifulSoup XML section node (<sec>).

    Returns
    -------
    str
        Section title, or an empty string if the section has no title.
    """
    # recursive=False: a section without title must not take its subsection title.
    title_tag = section_tag.find("title", recursive=False)
    return title_tag.get_text(strip=True) if title_tag else ""


def extract_materials_and_methods(
    article: BeautifulSoup,
    pmcid: str,
    logger: "loguru.Logger" = loguru.logger,
) -> str | None:
    """Extract the Materials and Methods text from a parsed XML article.

    Selection logic:
    1. Find sections (not subsections) whose title matches the Methods keywords.
    2. If none is found, return None.
    3. Otherwise, look for subsections of these Methods sections whose
       title matches the MD keywords.
    4. Return the MD subsections if any, otherwise the whole Methods sections.

    Parameters
    ----------
    article : BeautifulSoup
        Parsed XML article.
    pmcid : str
        Article identifier, used in log messages.
    logger : loguru.Logger
        Logger instance.

    Returns
    -------
    str | None
        Extracted text, or None if nothing can be extracted.
    """
    # Step 1: Methods sections, searched in section titles only.
    # A subsection is a <sec> inside another <sec>.
    methods_sections = []
    methods_pattern = re.compile("|".join(METHODS_KEYWORDS), re.IGNORECASE)
    for section in article.find_all("sec"):
        is_subsection = section.find_parent("sec") is not None
        # The section title is searched in the <title> tag of the section only.
        if not is_subsection and methods_pattern.search(get_section_title(section)):
            methods_sections.append(section)
    # Step 2: without Methods section, nothing is extracted.
    if not methods_sections:
        logger.warning(f"[{pmcid}] No Methods section found.")
        return None
    # Step 3: MD subsections inside the Methods sections.
    md_subsections = []
    md_pattern = re.compile("|".join(MD_KEYWORDS), re.IGNORECASE)
    for methods_section in methods_sections:
        for subsection in methods_section.find_all("sec"):
            # A subsection nested in an already selected one is skipped:
            # its text is already included in its parent's text.
            is_in_selected = any(
                parent in md_subsections for parent in subsection.parents
            )
            if not is_in_selected and md_pattern.search(get_section_title(subsection)):
                md_subsections.append(subsection)
    # Step 4: keep MD subsections if any, otherwise the whole Methods sections.
    selected_sections = md_subsections or methods_sections
    selected_titles = [get_section_title(section) for section in selected_sections]
    logger.info(f"[{pmcid}] Extracted sections: {selected_titles}.")
    # Keep the titles and paragraphs of the selected sections, including captions.
    # Table cells, formulas and labels are skipped.
    selected_texts = []
    for section in selected_sections:
        for element in section.find_all(["title", "p"]):
            # Skip elements inside a <p> (e.g. a list in a paragraph):
            # their text is already in the paragraph text.
            if element.find_parent("p"):
                continue
            selected_texts.append(element.get_text())
    # Join the texts of all selected sections, with a space between them.
    raw_methods_text = " ".join(selected_texts)
    # Collapse spaces and newlines of the XML layout.
    methods_text = re.sub(r"\s+", " ", raw_methods_text).strip()
    return methods_text or None


def extract_external_links(article: BeautifulSoup) -> list[str]:
    """Extract the unique HTTP and HTTPS URLs from the text of an article.

    Parameters
    ----------
    article : BeautifulSoup
        Parsed XML article.

    Returns
    -------
    list[str]
        Unique external links, in their order of appearance.
    """
    # Extract all HTTP and HTTPS URLs:
    # - \s  : stops at whitespace (spaces, tabs, newlines)
    # - < > : stops at XML/HTML tags and angle brackets
    # - ' " : stops at single and double quotes
    # - ( ) : stops at enclosing parentheses
    raw_urls = re.findall(
        r"https?://[^\s><'\"()]+", article.get_text(), flags=re.IGNORECASE
    )
    # Remove trailing punctuation, then duplicates (a dict keeps the order).
    return list(dict.fromkeys(url.rstrip(".,;()[]") for url in raw_urls))


def process_publications_full_text(
    parquet_path: Path,
    out_path: Path,
    xml_dir: Path,
    *,
    nb_test: int | None = None,
    logger: "loguru.Logger" = loguru.logger,
) -> None:
    """Download full-text XML and extract Methods sections and external links.

    XML files are saved one per article, so an interrupted run resumes where
    it stopped. The output Parquet file contains all publication metadata and
    the extracted fields, ready to be ingested in the database.

    Parameters
    ----------
    parquet_path : Path
        Parquet dataset produced by the Europe PMC scraper.
    out_path : Path
        Output Parquet file with metadata and extracted full-text fields.
    xml_dir : Path
        Directory where XML files are saved, one file per article.
    nb_test : int | None
        Maximum number of publications to process (debug mode). None means no limit.
    logger : loguru.Logger
        Logger instance.
    """
    all_publications = pd.read_parquet(parquet_path)
    # Only publications with a downloadable full text are processed.
    full_text_publications = all_publications[
        all_publications["is_full_text_available"]
    ]
    # Limit the number of publications to process if in debug mode.
    if nb_test:
        full_text_publications = full_text_publications.head(nb_test)
    total_count = len(full_text_publications)
    logger.info(f"Selected {total_count} publications with full text.")
    xml_dir.mkdir(parents=True, exist_ok=True)
    # Extract the full-text fields of each publication.
    extracted_rows = []
    pmcids = full_text_publications["publication_id_in_source"]
    for position, pmcid in enumerate(pmcids, start=1):
        logger.info(f"Processing publication {position}/{total_count} ({pmcid}).")
        materials_and_methods = None
        external_links = []
        article_xml = get_article_xml(pmcid, xml_dir, logger)
        if article_xml:
            # A single malformed XML must not stop the whole run.
            try:
                article = BeautifulSoup(article_xml, "xml")
            except (ParserRejectedMarkup, etree.XMLSyntaxError, ValueError) as error:
                logger.error(f"[{pmcid}] Failed to parse XML: {error}.")
            else:
                # The XML is parsed once for the methods and links extraction.
                materials_and_methods = extract_materials_and_methods(
                    article, pmcid, logger
                )
                external_links = extract_external_links(article)
        extracted_rows.append(
            {
                "publication_id_in_source": pmcid,
                "materials_and_methods": materials_and_methods,
                "external_links": external_links,
            }
        )
    # Add the extracted fields to all publications (empty without full text),
    # and save everything once.
    extracted_fields = pd.DataFrame(
        extracted_rows,
        columns=["publication_id_in_source", "materials_and_methods", "external_links"],
    )
    enriched_publications = all_publications.merge(
        extracted_fields, on="publication_id_in_source", how="left"
    )
    enriched_publications.to_parquet(out_path, index=False)
    extracted_count = extracted_fields["materials_and_methods"].notna().sum()
    logger.success(f"Extracted Methods for {extracted_count}/{total_count} papers.")
    logger.success(f"Saved {len(enriched_publications)} publications to {out_path}.")


@click.command(help="Download Europe PMC full-text XML and extract Methods and links.")
@click.option(
    "--parquet-path",
    type=click.Path(exists=True, file_okay=True, dir_okay=False, path_type=Path),
    required=True,
    help="Path to the Parquet dataset file.",
)
@click.option(
    "--debug",
    "is_in_debug_mode",
    is_flag=True,
    default=False,
    help="Enable debug mode.",
)
def run_main_from_cli(
    parquet_path: Path,
    *,
    is_in_debug_mode: bool = False,
) -> None:
    """CLI entry point for extracting full-text fields from Europe PMC papers."""
    # Save output, XML files and logs next to the input Parquet file.
    out_path = parquet_path.with_name(f"{parquet_path.stem}_full_text.parquet")
    xml_dir = parquet_path.parent / "xml"
    log_path = parquet_path.parent / "extract_europe_pmc_full_text.log"
    logger = create_logger(
        logpath=log_path, level="DEBUG" if is_in_debug_mode else "INFO"
    )
    logger.info(f"Saved logs to {log_path}.")
    nb_test = None
    if is_in_debug_mode:
        nb_test = 10
        logger.warning("Debug mode is ON.")
        logger.warning(f"Limiting number of publications to {nb_test}.")
    process_publications_full_text(
        parquet_path, out_path, xml_dir, nb_test=nb_test, logger=logger
    )


if __name__ == "__main__":
    run_main_from_cli()
