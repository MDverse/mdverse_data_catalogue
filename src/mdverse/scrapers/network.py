"""Common functions and network utilities."""

import json
import time
import zipfile
from enum import StrEnum
from io import BytesIO

import certifi
import dateparser
import httpx
import loguru
import pycurl
import remotezip
from selenium import webdriver
from selenium.common.exceptions import TimeoutException, WebDriverException
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as ec
from selenium.webdriver.support.ui import WebDriverWait

from ..models.date import DATETIME_FORMAT

# HTTP status codes for temporary errors: rate limiting and server errors.
TEMPORARY_ERROR_STATUS_CODES = {429, 500, 502, 503, 504}

# Bit 11 of the ZIP flags: the file name is encoded in UTF-8.
ZIP_UTF8_FLAG = 0x800


class HttpMethod(StrEnum):
    """HTTP methods."""

    GET = "GET"
    POST = "POST"
    HEAD = "HEAD"


def create_httpx_client(
    base_url: str = "",
) -> httpx.Client:
    """Create an HTTPX client with custom settings.

    https://www.python-httpx.org/advanced/clients/

    Parameters
    ----------
    base_url : str
        Base URL for the HTTP client.

    Returns
    -------
    httpx.Client
        Configured HTTPX client.
    """
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/111.0.0.0 Safari/537.36"
        ),
    }
    return httpx.Client(base_url=base_url, headers=headers)


def is_connection_to_server_working(
    client: httpx.Client, url: str, logger: "loguru.Logger" = loguru.logger
) -> bool:
    """Test connection to a web server.

    Parameters
    ----------
    client : httpx.Client
        The HTTPX client to use for making requests.
    url : str
        The URL endpoint.
    logger: "loguru.Logger"
        Logger for logging messages.

    Returns
    -------
    bool
        True if the connection is successful, False otherwise.
    """
    logger.debug("Testing connection to server...")
    response = make_http_request_with_retries(
        client, url, method=HttpMethod.GET, max_attempts=2, logger=logger
    )
    if not response:
        logger.error("Cannot connect to server.")
        return False
    if response and hasattr(response, "headers"):
        logger.debug(response.headers)
    return True


def make_http_request_with_retries(
    client: httpx.Client,
    url: str,
    method: HttpMethod = HttpMethod.GET,
    headers: dict | None = None,
    params: dict | None = None,
    data: dict | None = None,
    json: dict | None = None,
    timeout: int = 10,
    delay_before_request: float = 1.0,
    max_attempts: int = 3,
    retry_status_codes: set[int] | None = None,
    logger: "loguru.Logger" = loguru.logger,
) -> httpx.Response | None:
    """Make HTTP request with retries on failure.

    Parameters
    ----------
    client : httpx.Client
        The HTTPX client to use for making requests.
    url : str
        The URL to send the request to.
    method : HttpMethod
        The HTTP method to use for the request.
    headers : dict | None
        Dictionary of headers to include in the request.
    params : dict | None
        Dictionary of query parameters to include in the request URL.
        Used with GET requests.
    data : dict | None
        Dictionary of form data to include in the request body.
        Used with POST requests.
    json: dict | None
        Dictionary of JSON data to include in the request body.
        Used with POST requests.
    timeout : int
        Timeout for the HTTP request in seconds.
    max_attempts : int
        Maximum number of attempts to make.
    retry_status_codes : set[int] | None
        HTTP error status codes that trigger a new attempt.
        With other error status codes, give up immediately.
        If None, retry on all HTTP error status codes.
    logger : "loguru.Logger"
        Logger for logging messages.

    Returns
    -------
    httpx.Response | None
        The HTTP response if successful, None otherwise.

    Raises
    ------
    httpx.HTTPStatusError
        If the request returns a 202 code,
        indicating the request is accepted but not ready yet.
        This error is caught and retried.
    """
    logger.info(f"Sending HTTP {method} request to:")
    logger.info(url)
    for attempt in range(1, max_attempts + 1):
        try:  # ruff: ignore[too-many-statements-in-try-clause] PLW0717
            # First attempt, wait delay_before_request seconds,
            # Second attempt, wait delay_before_request + 10 seconds,
            # Third attempt, wait delay_before_request + 20 seconds, etc.
            wait_time = delay_before_request + (attempt - 1) * 10
            if attempt > 1:
                logger.info(f"Waiting {wait_time} seconds before retrying...")
            time.sleep(wait_time)
            response = client.request(
                method,
                url,
                headers=headers,
                params=params,
                data=data,
                json=json,
                follow_redirects=True,
                timeout=timeout,
            )
            response.raise_for_status()
            # Raise an error if status code is 202,
            # indicating the request is accepted but not ready yet.
            if response.status_code == 202:
                msg = "Status code 202. Request accepted but not ready yet."
                raise httpx.HTTPStatusError(
                    msg, request=response.request, response=response
                )
        except httpx.TimeoutException:
            logger.warning(f"Attempt {attempt}/{max_attempts} timed out.")
            logger.warning(f"Timeout: {timeout} seconds.")
        except httpx.RequestError as exc:
            # httpx.RequestError only has a .request attribute.
            logger.warning(f"Attempt {attempt}/{max_attempts} failed.")
            logger.debug("Query headers:")
            logger.debug(exc.request.headers)
            logger.warning(f"Error details: {exc}")
        except httpx.HTTPStatusError as exc:
            # httpx.HTTPStatusError has .request and .response attributes.
            logger.warning(f"Attempt {attempt}/{max_attempts} failed.")
            logger.warning(f"Status code: {exc.response.status_code}")
            logger.debug("Query headers:")
            logger.debug(exc.request.headers)
            logger.debug("Response headers:")
            logger.debug(exc.response.headers)
            if (
                retry_status_codes is not None
                and exc.response.status_code not in retry_status_codes
            ):
                logger.error("This error is not temporary. Giving up!")
                return None
        else:
            return response
        if attempt == max_attempts:
            logger.error(f"Maximum attempts ({max_attempts}) reached for URL:")
            logger.error(url)
            logger.error("Giving up!")
        else:
            logger.info("Retrying...")
    return None


def get_file_size_from_http_head_request(
    client: httpx.Client, url: str, logger: "loguru.Logger" = loguru.logger
) -> int | None:
    """Retrieve file size from HTTP HEAD request.

    Parameters
    ----------
    client : httpx.Client
        The HTTPX client to use for making requests.
    url : str
        The URL of the file.
    logger : "loguru.Logger"
        Logger for logging messages.

    Returns
    -------
    int | None
        File size in bytes if available, None otherwise.
    """
    logger.info("Retrieving file size from HTTP HEAD request")
    response = make_http_request_with_retries(
        client,
        url,
        method=HttpMethod.HEAD,
        timeout=30,
        delay_before_request=0.2,
        logger=logger,
    )
    size = None
    if response and response.headers:
        size = int(response.headers.get("Content-Length", 0))
        logger.info(f"File size: {size:,} bytes")
    else:
        logger.warning("Could not retrieve file size.")
    return size


def get_last_modified_date_from_http_head_request(
    client: httpx.Client, url: str, logger: "loguru.Logger" = loguru.logger
) -> str | None:
    """Retrieve the last modified date from HTTP HEAD request.

    Parameters
    ----------
    client : httpx.Client
        The HTTPX client to use for making requests.
    url : str
        The URL of the file.
    logger : "loguru.Logger"
        Logger for logging messages.

    Returns
    -------
    str | None
        Last modified date if available, None otherwise.
    """
    logger.debug("Retrieving last modified date from HTTP HEAD request")
    response = make_http_request_with_retries(
        client,
        url,
        method=HttpMethod.HEAD,
        timeout=30,
        delay_before_request=0.2,
        logger=logger,
    )
    last_modified = None
    if response and response.headers:
        last_modified_unformated = response.headers.get("Last-Modified")
        last_modified = (
            dateparser.parse(last_modified_unformated).strftime(DATETIME_FORMAT)
            if last_modified_unformated
            else None
        )
        if last_modified:
            logger.debug(f"Last modified date: {last_modified}")
        else:
            logger.warning("Last modified date not available.")
    else:
        logger.warning("Could not retrieve last modified date.")
    return last_modified


class RemoteZipFetcher:
    """Fetch parts of a remote ZIP file for remotezip, with httpx and retries.

    By default, remotezip uses requests and does not retry on temporary errors
    (e.g. 429 Too Many Requests). This class replaces its default fetcher.
    """

    def __init__(
        self,
        url: str,
        client: httpx.Client,
        *,
        logger: "loguru.Logger" = loguru.logger,
        **_kwargs: object,
    ) -> None:
        """Initialize the fetcher.

        Parameters
        ----------
        url : str
            The URL of the ZIP file.
        client : httpx.Client
            The HTTPX client to use for making requests.
        logger : "loguru.Logger"
            Logger for logging messages.
        **_kwargs : object
            Other options sent by remotezip (`support_suffix_range`), ignored.
        """
        self.url = url
        self.client = client
        self.logger = logger

    def _request(
        self, method: HttpMethod, headers: dict[str, str] | None = None
    ) -> httpx.Response:
        """Send an HTTP request and retry on temporary errors.

        Parameters
        ----------
        method : HttpMethod
            The HTTP method to use for the request.
        headers : dict[str, str] | None
            Dictionary of headers to include in the request.

        Returns
        -------
        httpx.Response
            The successful HTTP response.

        Raises
        ------
        remotezip.RemoteIOError
            If no successful response was obtained.
        """
        response = make_http_request_with_retries(
            self.client,
            self.url,
            method=method,
            headers={
                **(headers or {}),
                # Zenodo rejects (403) file downloads with the browser-like
                # User-Agent of the default client.
                "User-Agent": "mdverse",
                # Ask for uncompressed responses, to get the real size of the ZIP file.
                "Accept-Encoding": "identity",
            },
            timeout=30,
            delay_before_request=0.2,
            max_attempts=5,
            retry_status_codes=TEMPORARY_ERROR_STATUS_CODES,
            logger=self.logger,
        )
        if response is None:
            msg = f"HTTP {method} request failed"
            raise remotezip.RemoteIOError(msg)
        return response

    def _get_file_size(self) -> int:
        """Get the size of the ZIP file.

        Returns
        -------
        int
            Size of the ZIP file in bytes.

        Raises
        ------
        remotezip.RemoteIOError
            If the server does not provide the size of the file.
        """
        response = self._request(HttpMethod.HEAD)
        if "Content-Length" not in response.headers:
            msg = "Cannot get ZIP file size: missing Content-Length header"
            raise remotezip.RemoteIOError(msg)
        return int(response.headers["Content-Length"])

    def fetch(
        self, data_range: tuple[int, int | None], *, stream: bool = False
    ) -> remotezip.PartialBuffer:
        """Fetch a part of the ZIP file.

        Parameters
        ----------
        data_range : tuple[int, int | None]
            First and last positions of the bytes to fetch.
            (-n, None) stands for the last n bytes of the file.
        stream : bool
            Option sent by remotezip to read data sequentially.

        Returns
        -------
        remotezip.PartialBuffer
            The requested part of the ZIP file.

        Raises
        ------
        remotezip.RangeNotSupported
            If the server ignores the range and sends the whole file.
        """
        start, end = data_range
        if start < 0:
            # Some servers reject a request for the last n bytes of a file
            # smaller than n bytes. Use absolute positions instead.
            file_size = self._get_file_size()
            start, end = max(file_size + start, 0), file_size - 1
        range_header = remotezip.RemoteFetcher.build_range_header(start, end)
        response = self._request(HttpMethod.GET, headers={"Range": range_header})
        if "Content-Range" not in response.headers:
            msg = "The server does not support range requests"
            raise remotezip.RangeNotSupported(msg)
        first, last = remotezip.RemoteFetcher.parse_range_header(
            response.headers["Content-Range"]
        )
        return remotezip.PartialBuffer(
            BytesIO(response.content), first, last - first + 1, stream
        )


def get_zip_member_name(zip_info: zipfile.ZipInfo) -> str:
    """Get the name of a ZIP member, with the most likely encoding.

    Names not flagged as UTF-8 are decoded as CP437 by zipfile,
    but some tools write UTF-8 names without setting the flag.
    Names in other encodings (e.g. GBK) cannot be identified reliably
    and are left as decoded by zipfile.

    Parameters
    ----------
    zip_info : zipfile.ZipInfo
        ZIP member.

    Returns
    -------
    str
        Name of the ZIP member.
    """
    # Name flagged as UTF-8, or already corrected by zipfile
    # with the Unicode copy stored in the archive.
    if (
        zip_info.flag_bits & ZIP_UTF8_FLAG
        or zip_info.filename != zip_info.orig_filename
    ):
        return zip_info.filename
    # Recover the original bytes and try UTF-8.
    try:
        return zip_info.orig_filename.encode("cp437").decode("utf-8")
    except UnicodeDecodeError:
        return zip_info.filename


def get_zip_file_content_from_http_request(
    url: str, logger: "loguru.Logger" = loguru.logger
) -> list:
    """Retrieve ZIP file content from HTTP request.

    Parameters
    ----------
    url : str
        The URL of the ZIP file.
    logger : "loguru.Logger"
        Logger for logging messages.

    Returns
    -------
    list
        Content of the ZIP file if successful, empty list otherwise.
    """
    file_list = []
    logger.info("Retrieving zip file content of:")
    logger.info(url)
    with create_httpx_client() as client:
        try:
            with remotezip.RemoteZip(
                url, session=client, fetcher=RemoteZipFetcher, logger=logger
            ) as zip_file:
                zip_items = zip_file.infolist()
        except Exception as e:  # ruff: ignore[blind-except]
            logger.error(f"Cannot retrieve ZIP file: {e}")
            return file_list
    for file_item in zip_items:
        # Only consider files, not directories.
        if not file_item.is_dir():
            file_list.append(
                {
                    "file_name": get_zip_member_name(file_item),
                    "file_size": file_item.file_size,
                }
            )
    logger.debug(f"Found {len(file_list)} files in the ZIP file")
    return file_list


def parse_response_headers(headers_bytes: bytes) -> dict[str, str]:
    """Parse HTTP response header from bytes to a dictionary.

    Returns
    -------
    dict
        A dictionary of HTTP response headers.
    """
    headers = {}
    headers_text = headers_bytes.decode("utf-8")
    for line in headers_text.split("\r\n"):
        if ": " in line:
            key, value = line.split(": ", maxsplit=1)
            headers[key] = value
    return headers


def send_http_request_with_retries_pycurl(
    url: str,
    data: dict | None = None,
    delay_before_request: float = 1.0,
    logger: "loguru.Logger" = loguru.logger,
) -> dict:
    """Query the Figshare API and return the JSON response.

    Parameters
    ----------
    url : str
        URL to send the request to.
    data : dict, optional
        Data to send in the request body (for POST requests).
    delay_before_request : float, optional
        Time to wait before sending the request, in seconds.

    Returns
    -------
    dict
        A dictionary with the following keys:
        - status_code: HTTP status code of the response.
        - elapsed_time: Time taken to perform the request.
        - headers: Dictionary of response headers.
        - response: JSON response from the API.
    """
    # First, we wait.
    # https://docs.figshare.com/#figshare_documentation_api_description_rate_limiting
    # "We recommend that clients use the API responsibly
    # and do not make more than one request per second."
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36"
        ),
        "Content-Type": "application/json",
    }
    time.sleep(delay_before_request)
    results = {}
    # Initialize a Curl object.
    curl = pycurl.Curl()
    # Set the URL to send the request to.
    curl.setopt(curl.URL, url)
    # Add headers as a list of strings.
    headers_lst = [f"{key}: {value}" for key, value in headers.items()]
    curl.setopt(curl.HTTPHEADER, headers_lst)
    # Handle SSL certificates.
    curl.setopt(curl.CAINFO, certifi.where())
    # Follow redirect.
    curl.setopt(curl.FOLLOWLOCATION, True)  # ruff: ignore[boolean-positional-value-in-call]
    # If data is provided, set the request to POST and add the data.
    if data is not None:
        curl.setopt(curl.POST, True)  # ruff: ignore[boolean-positional-value-in-call]
        data_json = json.dumps(data)
        curl.setopt(curl.POSTFIELDS, data_json)
    # Capture the response body in a buffer.
    body_buffer = BytesIO()
    curl.setopt(curl.WRITEFUNCTION, body_buffer.write)
    # Capture the response headers in a buffer.
    header_buffer = BytesIO()
    curl.setopt(curl.HEADERFUNCTION, header_buffer.write)
    # Perform the request.
    curl.perform()
    # Get the HTTP status code.
    status_code = curl.getinfo(curl.RESPONSE_CODE)
    results["status_code"] = status_code
    # Get elapsed time.
    elapsed_time = curl.getinfo(curl.TOTAL_TIME)
    results["elapsed_time"] = elapsed_time
    # Close the Curl object.
    curl.close()
    # Get the response headers from the buffer.
    response_headers = parse_response_headers(header_buffer.getvalue())
    results["headers"] = response_headers
    # Get the response body from the buffer.
    response = body_buffer.getvalue()
    # Convert the response body from bytes to a string.
    response = response.decode("utf-8")
    # Convert the response string to a JSON object.
    try:
        response = json.loads(response)
    except json.JSONDecodeError:
        logger.error("Error decoding JSON response:")
        logger.error(response[:100])
        response = None
    results["response"] = response
    return results


def get_html_page_with_selenium(
    url: str, tag: str = "body", logger: "loguru.Logger" = loguru.logger
) -> str | None:
    """Get HTML page content using Selenium.

    Parameters
    ----------
    url : str
        URL of the web page to retrieve.
    tag : str, optional
        HTML tag to wait for before retrieving the page content (default is "body").

    Returns
    -------
    str | None
        HTML content of the page, or None if an error occurs.
    """
    options = Options()
    options.add_argument("--headless")
    options.add_argument("--enable-javascript")
    page_content = ""
    logger.info("Retrieving page with Selenium:")
    logger.info(url)
    try:
        driver = webdriver.Chrome(options=options)
        driver.get(url)
        page_content = (
            WebDriverWait(driver, 5)
            .until(ec.visibility_of_element_located((By.CSS_SELECTOR, tag)))
            .text
        )
        driver.quit()
    except TimeoutException:
        logger.error("Timeout while retrieving page:")
        logger.error(url)
    except WebDriverException as e:
        logger.error("Cannot retrieve page:")
        logger.error(url)
        logger.debug(f"Selenium error: {e}")
        return None
    if not page_content:
        logger.error("Retrieved page content is empty.")
        return None
    return page_content
