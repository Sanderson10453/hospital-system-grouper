## Imports
import logging
import os
import re
from datetime import date, timedelta
from io import BytesIO
from pathlib import Path

import pandas as pd
import pyspark.pandas as pspd
import requests
import selenium.common.exceptions
from pyspark.dbutils import DBUtils
from pyspark.sql import SparkSession, Window, DataFrame
from pyspark.sql import functions as sf
from pyspark.sql.types import FloatType, IntegerType, StringType, StructField, StructType
from requests.adapters import HTTPAdapter
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from seleniumwire import webdriver
from urllib3.util.retry import Retry

## Formatters
def identifier(value: str) -> str:
    """Validate a Unity Catalog identifier so it is safe to interpolate into SQL."""
    if not re.fullmatch(r"[A-Za-z0-9_]+", value):
        raise ValueError(f"Invalid identifier: {value!r}")
    return value

def csv_list(value: str) -> list:
    """Split a comma-separated widget value into an upper-cased list."""
    return [v.strip().upper() for v in value.split(",") if v.strip()]

def build_session(total_retries: int = 5, backoff_factor: float = 1.0) -> requests.Session:
    """
    Return a requests.Session that retries GETs on connection errors, 429 and 5xx with exponential backoff.

    Parameters
    ---------
        total_retries : int
            The number of retries before the session raises an error

        backoff_factor : flot
            The amount of time between retries

    Returns
    -------
        session : requests.Session
            A request session that will retry the API for a select list of failures
    """
    # Setting up the logic for request retries in our session
    retry = Retry(
        total=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )

    # Building the session
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "databricks-cms-tin-pipeline/1.0", "Accept": "application/json"})

    return session

### Meta Data and QA Class
class MetaData:
    ## Attributes
    # HTTPS
    CONNECT_TIMEOUT_S = 10
    READ_TIMEOUT_S = 300

    # Id for CMS API Data
    UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


    def __init__(self):


        # Create spark session and utils
        self.spark = SparkSession.builder.getOrCreate()
        self.dbutils = DBUtils(self.spark)

        ## Widget params
        self.CATALOG = identifier(self.dbutils.widgets.get("catalog"))
        self.SCHEMA = identifier(self.dbutils.widgets.get("schema"))
        self.CATALOG_URL = self.dbutils.widgets.get("catalog_url")
        self.ENROLLMENTS_SERIES = self.dbutils.widgets.get("enrollments_series")
        self.ENROLLMENTS_SERIES_ID = self.dbutils.widgets.get("enrollments_series_id")
        self.HOA_SERIES_ID = self.dbutils.widgets.get("hoa_series_id")
        self.KEEP_STATES = csv_list(self.dbutils.widgets.get("keep_states"))
        self.ZIP_FIX_STATES = csv_list(self.dbutils.widgets.get("zip_fix_states"))
        self.PAGE_SIZE = int(self.dbutils.widgets.get("page_size"))
        self.FRESHNESS_DAYS = int(self.dbutils.widgets.get("freshness_days"))

        # Creating the session
        self.http = build_session()


        # Logging
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s", force=True)
        for noisy in ("py4j", "urllib3"):
            logging.getLogger(noisy).setLevel(logging.WARNING)
        self.log = logging.getLogger("cms_tin_pipeline")


    ## Helper Methods
    def _get_json(self, session: requests.Session, url: str, params: dict = None):
        """
        GET a URL with connect/read timeouts and return the decoded JSON body (raises on HTTP errors).

        Parameters
        ----------
            session : requests.Session
                The session used to send the requests

            url : str
                The website to send the request

            params : dict
                The header params for the request

        Returns
        -------
            response : JSON
                The response as a JSON object

        """
        # Getting the response
        resp = session.get(url, params=params, timeout=(self.CONNECT_TIMEOUT_S, self.READ_TIMEOUT_S))
        resp.raise_for_status()

        # Returning a json object
        return resp.json()

    def _load_cms_catalog(self , session: requests.Session, url: str) -> dict:
        """
        Download the CMS DCAT-US v3 catalog (data.json) and check it has the expected top-level arrays.

        Parameters
        ----------
            session : requests.Session
                The session used to send the requests

            url : str
                The website to send the request

        Returns
        -------
            catalog : dict
                The CMS data catalog
        """
        catalog = self._get_json(session, url)

        # Starting the loop
        for key in ("dataset", "datasetSeries"):
            if key not in catalog:
                raise KeyError(f"data.json is missing '{key}'; the catalog structure may have changed")
        self.log.info("Loaded %s: %d datasets, %d series (modified %s)",
                 url, len(catalog["dataset"]), len(catalog["datasetSeries"]), catalog.get("modified"))
        return catalog


    def _extract_uuid(self, url: str):
        """Return the first dataset UUID found in a data.cms.gov URL, or None."""
        # The regex match on UUID on the page
        match = self.UUID_RE.search(url or "")
        return match.group(0) if match else None


    def _find_series(self, catalog: dict, *keys: str) -> dict:
        """Find a datasetSeries by title (case-insensitive) or by the series UUID embedded in its @id."""
        # Creating the dict of datasets
        wanted = {k.strip().lower() for k in keys if k}

        # If the data series is in our wanted dict, then return it
        for series in catalog["datasetSeries"]:
            if series.get("title", "").strip().lower() in wanted or self._extract_uuid(series.get("@id")) in wanted:
                return series
        raise LookupError(f"No datasetSeries matches {sorted(wanted)}")


    def resolve_latest(self, catalog: dict, *series_title_or_id: str) -> dict:
        """
        Return metadata for the latest release of a series: ids, title, dates, API URL and CSV downloadURL.
        `dataset_id` is the version-specific UUID (it changes every release), so it is used for idempotency.
        The series UUID is a 'latest' alias whose data changes each month.
        """
        series = self._find_series(catalog, *series_title_or_id)
        last_id = series["last"]["@id"]
        release = next((d for d in catalog["dataset"] if d.get("@id") == last_id), None)
        if release is None:
            raise LookupError(f"Series '{series['title']}' points to {last_id}, which is not in 'dataset'")

        dists = release.get("distribution", [])
        apis = [d for d in dists if d.get("format") == "API" and d.get("accessURL")]
        versioned_api = next((d["accessURL"] for d in apis if d.get("description") != "latest"), None)
        api_url = versioned_api or (apis[0]["accessURL"] if apis else None)
        csv = next((d for d in dists if d.get("mediaType") == "text/csv"), {})
        temporal = (release.get("temporal") or [{}])[0]

        info = {
            "series_title": series["title"],
            "series_id": self._extract_uuid(series["@id"]),
            "dataset_id": self._extract_uuid(api_url),
            "title": release["title"],
            "modified": release.get("modified"),
            "temporal_start": temporal.get("startDate"),
            "temporal_end": temporal.get("endDate"),
            "api_url": api_url,
            "csv_url": csv.get("downloadURL"),
        }
        self.log.info("Resolved '%s' -> %s (dataset_id=%s, modified=%s, period %s..%s)",
                 info["series_title"], info["title"], info["dataset_id"], info["modified"],
                 info["temporal_start"], info["temporal_end"])
        return info

    def get_latest_cms_meta_data(self):
        """
        This method grabs the metadata from the CMS API for data related to
            - Dataset Title
            - Modified Date
            - API URL
            - CSV URL
            - etc.

        Returns
        -------
            enrollments : dict
                A dictionary of hospital enrollment dataset properties

            hoa : dict
                A dictionary of hospital all ownersn dataset properties
        """


        # Loading the cms catalog of datasets
        cms_catalog = self._load_cms_catalog(self.http, self.CATALOG_URL)

        ## Finding the most recent datasets
        # Hospital Enrollments
        self.enrollments = self.resolve_latest(cms_catalog, self.ENROLLMENTS_SERIES, self.ENROLLMENTS_SERIES_ID)

        # Hospital All Owners
        hoa = self.resolve_latest(cms_catalog, self.HOA_SERIES_ID)  # identifies the real title of the 'HOA' dataset

        return self.enrollments, hoa
