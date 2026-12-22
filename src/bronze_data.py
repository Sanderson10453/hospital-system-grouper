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
from meta_data import MetaData
from pyspark.dbutils import DBUtils
from pyspark.sql import SparkSession, Window, DataFrame
from pyspark.sql import functions as sf
from pyspark.sql.types import FloatType, IntegerType, StringType, StructField, StructType
from requests.adapters import HTTPAdapter
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from seleniumwire import webdriver
from urllib3.util.retry import Retry

class BronzeData(MetaData):


    def fetch_total_rows(self, session: requests.Session, api_url: str) -> int:
        """
        Return total_rows from the data-api /data/stats endpoint.

        Parameters
        ----------
            session : requests.Session
                The session used to send the requests

            api_url : str
                The URL for the CMS dataset api

        Returns
        -------
            Number of total rows from api : int
        """
        return int(self._get_json(session, f"{api_url}/stats")["total_rows"])


    def _iter_pages(self, session: requests.Session, api_url: str, page_size: int):
        """
        Yield pages (lists of dicts) from the data-api using size/offset until a short or empty page.

        Parameters
        ----------
            session : requests.Session
                The session used to send the requests

            api_url : str
                The URL for the CMS dataset api

            page_size : int
                The number of results per page for pagination
        """
        offset = 0
        while True:
            page = self._get_json(session, api_url, params={"size": page_size, "offset": offset})
            if not page:
                return
            self.log.info("Fetched %d rows at offset %d", len(page), offset)
            yield page
            if len(page) < page_size:
                return
            offset += page_size


    def _rows_to_df(self, rows: list) -> DataFrame:
        """
        Convert API rows to an all-string Spark DataFrame, keeping CMS column names and order.

        Parameters
        ----------
            rows : list
                The API rows to convert to a dataframe

        Returns
        -------
            df : spark.DataFrame
        """
        columns = list(dict.fromkeys(k for r in rows for k in r))
        schema = StructType([StructField(c, StringType()) for c in columns])
        data = [tuple(None if r.get(c) is None else str(r.get(c)) for c in columns) for r in rows]
        return self.spark.createDataFrame(data, schema)


    def _release_already_loaded(self, table: str, dataset_id: str) -> bool:
        """True if bronze already holds rows for this version-specific dataset id."""
        if not self.spark.catalog.tableExists(table):
            return False
        return self.spark.table(table).where(sf.col("_source_dataset_id") == dataset_id).limit(1).count() > 0


    def ingest_bronze(self, session: requests.Session, release: dict, table: str, page_size: int) -> int:
        """Append the release to bronze with lineage columns; skip if already loaded. Returns rows written."""
        if self._release_already_loaded(table, release["dataset_id"]):
            self.log.info("Release %s (%s) already in %s; skipping load", release["dataset_id"], release["title"], table)
            return 0

        rows = [r for page in self._iter_pages(session, release["api_url"], page_size) for r in page]
        df = (self._rows_to_df(rows)
              .withColumn("_ingested_at", sf.current_timestamp())
              .withColumn("_source_dataset_id", sf.lit(release["dataset_id"]))
              .withColumn("_source_modified", sf.to_date(sf.lit(release["modified"]))))

        if self.spark.catalog.tableExists(table):
            df.writeTo(table).option("mergeSchema", "true").append()
        else:
            # Column mapping keeps the raw CMS column names (spaces, hyphens) unchanged in bronze.
            df.writeTo(table).tableProperty("delta.columnMapping.mode", "name").create()
        self.log.info("Wrote %d rows for %s to %s", len(rows), release["dataset_id"], table)
        return len(rows)


    # rows_written = ingest_bronze(http, enrollments, BRONZE_TABLE, PAGE_SIZE)
    # api_total_rows = fetch_total_rows(http, enrollments["api_url"])
    # log.info("Rows written this run: %d; /data/stats total_rows: %d", rows_written, api_total_rows)
    # display(spark.sql(f"""
    #     SELECT _source_dataset_id, _source_modified, COUNT(*) AS row_count, MAX(_ingested_at) AS ingested_at
    #     FROM {BRONZE_TABLE} GROUP BY ALL ORDER BY _source_modified DESC"""))
