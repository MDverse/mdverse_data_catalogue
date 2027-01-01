# Europe PMC documentation

> Europe PMC is a free archive of published biomedical and life sciences literature, and serves as a long-term, online archive for peer-reviewed research publications.  (PubMed abstracts, PubMed Central full texts and preprints).

## API

### Documentation

- Website: <https://europepmc.org/>
- [API documentation](https://europepmc.org/RestfulWebService)

### Token

No token is needed to access the Europe PMC API.

### Base URL

<https://www.ebi.ac.uk/europepmc/webservices/rest>

### Query

[Search guide](https://europepmc.org/userGuide#search-tips)

### Rate limiting

The rate limit is

> 10 requests per second (or 500 per minute). [...] Exceeding the limit queues your requests, and excessive traffic may result in timeouts.

Source: [Europe PMC web services forum](https://groups.google.com/a/ebi.ac.uk/g/epmc-webservices/c/x3PLL09mels)


## Publications

### Search for MD-related publications

- Endpoint: `/search`
- HTTP method: GET

We search for all MD publications, even without full text:

```none
"molecular dynamics"
```

The GET parameters look like this:

```json
{
    "query": "\"molecular dynamics\"",
    "format": "json",
    "resultType": "core",
    "pageSize": 50,
    "cursorMark": "*"
}
```

`resultType: core` returns all the metadata. To get the next page, set `cursorMark` to the `nextCursorMark` of the response.

Each publication is validated with the [`PublicationMetadata`](../src/mdverse/models/publication.py) data model:

- Publications without a DOI, a title or an identifier are skipped, as well as duplicated DOIs.
- The identifier is the PMCID, or the Europe PMC id if there is no PMCID (e.g. preprints).
- HTML is removed from titles and abstracts.
- `is_full_text_available` is true for open-access publications with a PMCID.

Example of publications related to molecular dynamics:

- [MD Simulation Reveals a Trimerization-Enhanced Interaction of CD137L with CD137](https://europepmc.org/article/PMC/PMC11899465)
- [Accessing a hidden conformation of the maltose binding protein using accelerated molecular dynamics](https://europepmc.org/article/PMC/PMC3080849)
- [Membrane sculpting by F-BAR domains studied by molecular dynamics simulations](https://europepmc.org/article/PMC/PMC3561051)

### Get the full text in XML for a given publication

- Endpoint: `/{pmcid}/fullTextXML`
- HTTP method: GET

Example publication "MDverse, shedding light on the dark matter of molecular dynamics simulations.":

- [web view](https://europepmc.org/article/PMC/PMC11364437)
- [API view](https://www.ebi.ac.uk/europepmc/webservices/rest/PMC11364437/fullTextXML)

The script [`scripts/extract_europe_pmc_full_text.py`](../scripts/extract_europe_pmc_full_text.py) downloads the XML of each publication with `is_full_text_available`, and saves it in `xml/{pmcid}.xml`. An interrupted run restarts where it stopped.

It then extracts two fields, saved in a new Parquet file with all the publications:

- `materials_and_methods`: text of the Materials and Methods section.
- `external_links`: all the unique URLs found in the article.

#### Extract the Materials and Methods

The script finds the Methods sections from their title (e.g. `method`, `protocol`, `simulation details`). It keeps only their MD subsections (`molecular dynamics` or `MD` in the title), or the whole sections if there are none. Without a Methods section, the field stays empty.

For example, this XML ([JATS](https://jats.nlm.nih.gov/) format):

```xml
<sec>
  <title>2. Methods</title>
  <sec>
    <title>2.1. MD simulations</title>
    <p>Simulations were run with GROMACS.</p>
  </sec>
</sec>
```

gives this text:

```none
2.1. MD simulations Simulations were run with GROMACS.
```

Titles, paragraphs and captions are kept. Table cells, formulas and labels are removed.

### Processing time

| Step | Publications | Duration |
| ---- | ------------ | -------- |
| Search | 280,358 | 3 h |
| Full text | 113,393 | about 15 days |

The full-text download is slow because the server is unstable:

- a request takes 1 to 3 s,
- about 1 in 10 fails (HTTP 500) and is retried after about 10 s,
- the speed varies from 130 to 360 publications per hour.
