#################################################
### Author: Spenser
### Date : 9th of December 2026
### Description: Add description....
##################################################


### Import Modules
import difflib
import os
import re
import zipfile
from datetime import date, timedelta
from functools import reduce, cached_property
from io import BytesIO
from pathlib import Path

import bs4
import networkx as nx
import pandas as pd
import pyspark.pandas as pspd
import requests
from pyspark.sql import SparkSession, Window, DataFrame
from pyspark.sql import functions as sf
from pyspark.sql.types import FloatType, IntegerType, StringType, StructField, StructType
import selenium.common.exceptions
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from seleniumwire import webdriver

### Main Class
class TinTable:

    ## Class Attributes
    # States we want to include in the final table
    STATE_LS = ['NY', 'NJ', 'CT'
                ,'MA','FL', 'PA']

    # States for Zip code Cleaning
    NEWENGLAND_LS = ['CT', 'MA', 'ME',
                     'NH', 'NJ', 'RI'
                     ,'VT']




    def __init__(self, chromedriver_loc : str|Path):
        # Links and dates
        self.hoa_base_url = 'https://data.cms.gov/data-api/v1/dataset/029c119f-f79c-49be-9100-344d31d10344/data'
        self.he_base_url = 'https://data.cms.gov/data-api/v1/dataset/f6f6505c-e8b0-4d57-b258-e2b94133aaf2/data'
        self.base_cms_url = 'https://data.cms.gov/provider-characteristics/hospitals-and-other-facilities/hospital-enrollments'
        self.curr_date = date.today().strftime('%m_%d_%Y')
        self.date_range = [(date.today() - timedelta(days)).strftime('%m_%d_%Y') for days in range(30)]

        # Create spark session
        self.spark = SparkSession.builder.getOrCreate()

        # Webdriver
        @cached_property
        def driver(self) -> webdriver.Chrome:
            """Internal method to only call the webdriver when needed"""
            service = Service(executable_path = chromedriver_loc)
            options = webdriver.ChromeOptions()
            options.add_argument('--headless=new')
            return webdriver.Chrome(service = service, options = options)

        def close(self):
            """For when it's time to YEET the Webdriver."""
            self.driver.quit()

    ## Helper Methods
    def _excel_scraping_addys(self) -> str:
        """
        This internal method uses seleniumwire to go to the CMS site and grab the additional addresses from the hospital
        enrollment page.

        Returns
        -------
            url : str
                    A string URL that has the excel file.
        """

        # CSS selectors
        additional_addys_css = 'div.DatasetResources__related-item:nth-child(3) [href]'

        # Grabbing the contents
        self.driver.get(self.base_cms_url)
        self.driver.implicitly_wait(2)

        # Declaring vars
        links_addy = None
        max_failures = 10
        failures = 0
        success = False
        # Looping 10 times - usually works on the second time
        while not success and failures < max_failures:
            try:
                # Addresses
                addys = self.driver.find_element(By.CSS_SELECTOR, additional_addys_css)
                links_addy = addys.get_attribute('href')

                # If successful
                print(links_addy)
                success = True

            except selenium.common.exceptions.NoSuchElementException:
                failures += 1
                print('Scraping sucks, cannot find addys, retrying...')

        # We weren't succesful in the previous block, raise the most recent exception
        if not success or links_addy is None: raise selenium.common.exceptions.InvalidSelectorException

        return links_addy


    def _excel_scraping_npis(self) -> str:
        """
        This internal method uses seleniumwire to go to the CMS site and grab the additional addresses from the hospital
        enrollment page.

        Returns
        -------
            url : str
                    A string URL that has the excel file.
        """

        # CSS selectors
        additional_npis_css = 'div.DatasetResources__related-item:nth-child(2) [href]'

        # Grabbing the contents
        self.driver.get(self.base_cms_url)
        self.driver.implicitly_wait(2)

        # Declaring vars
        links_npi = None
        max_failures = 10
        failures = 0
        success = False

        # Looping 10 times - usually works on the second time
        while not success and failures < max_failures:
            try:
                # NPIs
                npis = self.driver.find_element(By.CSS_SELECTOR, additional_npis_css)
                links_npi = npis.get_attribute('href')

                # If successful
                print(links_npi)
                success = True

            except selenium.common.exceptions.NoSuchElementException:
                failures += 1
                print('Scraping sucks, cannot find npis, retrying...')

        # We weren't succesful in the previous block, raise the most recent exception
        if not success or links_npi is None: raise selenium.common.exceptions.InvalidSelectorException

        return links_npi

    def _get_irs_files(self) -> list[str]:
        """
        This internal method creates a list of all the IRS 990 forms that we will use to create
        our TIN dataset.

        Returns
        -------
            irs_fils : list(str)
                A list of the urls
        """
        ## Attributes
        base_irs_url = 'https://www.irs.gov/charities-non-profits/exempt-organizations-business-master-file-extract-eo-bmf'
        irs_files = []
        file_names = [f'eo_{state.lower()}.csv' for state in self.STATE_LS]


        # CSS selectors
        csv_table = '.table [href]'

        # Grabbing the contents
        self.driver.get(base_irs_url)
        self.driver.implicitly_wait(2)


        # Find all the links
        states = self.driver.find_elements(By.CSS_SELECTOR, csv_table)

        # Looping through the states table
        for s in states:
            link = str(s.get_attribute('href'))

            for fname in file_names:

                # If successful
                if link.endswith(fname):
                    irs_files.append(link)

        return irs_files

    def _get_irs_df(self) -> DataFrame:
        """
        This internal method creates a pyspark dataframe from all the IRS
        file links of 990 forms.

        Returns
        -------
        irs_df : pyspark Dataframe
            A dataframe of the 990s we will use for TINs
        """
        irs_links = self._get_irs_files()

        #Declaring stuff
        irs_df = self.spark.createDataFrame([], StructType([]))

        ##Looping to get Combined df
        for link in irs_links:
            irs_df_int = (self.spark.createDataFrame(pd.read_csv(BytesIO(requests.get(link).content)))
                            .filter((sf.col('FOUNDATION')==12) |
                                    (sf.trim(sf.upper(sf.col('NTEE_CD')))
                                        .between(sf.lit('E20'), sf.lit('E50')))
                                    ))

            irs_df = irs_df.unionByName(irs_df_int, allowMissingColumns = True)

        return irs_df

    def _delete_cache(self):
        """
        This internal method deletes the existing cache of dolthub data
        """

        # Delete the previous version
        try:
            # Communicating the writing location
            print(f"You're working in the following dir: {Path.cwd()}")

            # Removing the old cache
            old_cache_dir = Path.cwd()
            old_cache = [f for f in old_cache_dir.iterdir() if 'dolt_cache' in f.stem][0]
            old_cache.unlink()

            # Confirming
            print(f'Removed Previous Cache: {old_cache}')

        except (FileNotFoundError, IndexError) as e:
            print(f'File not found at the expected location: {e}')

    def _get_dolthub_df(self) -> DataFrame:
        """
        This internal method pulls the TIN data from Dolthub - the hope is to deprecate this method
        and use IRS 990 data instead.

        Returns
        -------
            DataFrame : pyspark dataframe
                The dolthub hospital dataset

        """
        ## Attributes
        owner, database, commit_ref = 'dolthub', 'standard-charge-files', 'main'
        dolt_url = f'https://www.dolthub.com/api/v1alpha1/{owner}/{database}/{commit_ref}'
        cnt_query = r"SELECT count(*) FROM `hospitals` where enrollment_state IN ('NY', 'NJ', 'PA', 'MA', 'CT', 'FL')"
        query_format_string = \
            r"SELECT * FROM `hospitals` where enrollment_state IN ('NY', 'NJ', 'PA', 'MA', 'CT', 'FL') LIMIT {offset},{size}"

        ## Checking for Cache Creating a cache
        for date in self.date_range:
            dolt_cache_fname = Path.cwd().joinpath(f'dolt_cache_{date}.txt')

            # If the file exists, read it
            if dolt_cache_fname.is_file():
                return self.spark.createDataFrame(pd.read_csv(dolt_cache_fname, sep = '|'))


            # Send the Request
            else:

                # Dolt Df
                dolt_df = self.spark.createDataFrame([], StructType([]))

                # Getting the Row counts
                r_cnt = requests.get(dolt_url, params = {'q' : cnt_query})
                r_cnt = r_cnt.json()
                cnts = int([cnt for cnt in (r_cnt['rows'])[0].values()][0])

                # Sending the Request
                for i in range(0, cnts, 1000):
                    query = query_format_string.format(size = 1000, offset = i)

                    r = requests.get(
                        dolt_url,
                        params = {"q": query}
                    ).json()

                    dolt_int = (self.spark.createDataFrame(pd.DataFrame(r['rows']))
                                    .select('enrollment_id', 'tin')
                                    .withColumnRenamed('enrollment_id', 'ENROLLMENT ID')
                                    .distinct()
                            )

                    # Appending
                    dolt_df = dolt_df.unionByName(dolt_int, allowMissingColumns = True)

                    # Incrementing up
                    print(f'Dolt Chunk Number: {i}')

        ## Writing the cache (cash moneyyy)
        # Delete Previous Cache
        self._delete_cache()

        # Creating the file name
        dolt_cache_fname = Path.cwd().joinpath(f'dolt_cache_{self.curr_date}.txt')

        # Writing the cache to csv
        dolt_df.write.csv(str(dolt_cache_fname), sep = '|')

        return dolt_df

    def _current_tins_df(self, catalog, schema, table) -> DataFrame:
        """
        This internal method grabs the data from the current TIN table for comparison

        Returns
        -------
        tin_df : DataFrame
            A pypark dataframe of the most recent TIN table
        """
        tin_query = f'''
                    select distinct
                    TIN
                    ,system
                    from {catalog}.{schema}.{table}
                    where len(trim(isnull(system, ''))) != 0;
                    '''

        return self.spark.sql(tin_query)

    def _get_cms_data(self, url : str) -> DataFrame:
        """
        This internal method will grab the CMS data for a given URL and create
        a pyspark Dataframe

        Parameters
        ----------
            url : str
                This will be a string representation of the CMS we want to pull

        Returns
        -------
            df : pyspark DataFrame
                This is the dataframe that corresponds to the url supplied
        """

        ## Attributes
        chunksize = 1000
        total_rows = (requests.get(f'{url}/stats').json())['total_rows']
        df = self.spark.createDataFrame([], StructType([]))

        # Hacky way to retry getting the requested data 20 times since our
        # connection keeps being rejected halfway through the run
        print(f"Starting loop from {url}")
        for _ in range(20):
            try:
                for offset in range(0, total_rows, chunksize):
                    data_int = (requests.get(url
                                            , params={'offset': offset, 'size' : chunksize})
                            .json())
                    df_int = self.spark.createDataFrame(data_int)

                    # Appending
                    # If empty, make first int dataframe the main, else append
                    if df.isEmpty():
                        df = df_int

                    else:
                        df = df.unionByName(df_int, allowMissingColumns = True)
                    print(f"Row Number {offset}")

            except:
                continue
            else:
                break

        return df

    def format_hospital_enrollments(self) -> DataFrame:
        """
        This method will create the hospital enrollments dataset and format
        the dataset to correctly have zip codes.

        Returns
        -------
            he_df : pyspark dataframe
                This is the hospital enrollments dataset
        """
        ## Create the Hospital Enrollment Dataset
        he_df = self._get_cms_data(self.he_base_url)

        # Format Dataset
        he_df = (he_df
                    .filter(sf.col('ENROLLMENT STATE').isin(self.STATE_LS))
                    # For zips > 5 digits, remove last 4 digits
                    .withColumn('ZipCode', sf.when(sf.length(sf.col('ZIP CODE')) > 5
                                                    ,sf.substring(sf.concat(sf.lit('00000'), sf.substring(sf.col('ZIP CODE').cast(StringType()), 1,5)), -5, 5))
                                            .otherwise(sf.substring(sf.concat(sf.lit('00000'), sf.col('ZIP CODE').cast(StringType())), -5, 5))
                                )
                    .drop('PROVIDER TYPE TEXT', 'ZIP CODE')
                )

        return he_df

    def format_hospital_owners(self):
        """
        This method will create the hospital all owners dataset after
        extensive filtering.

        Returns
        -------
            ha_df : pyspark DataFrame
                This is the all owners dataset
        """
        ## Attributes
        owner_code_ls = [1, 3, 34
                         ,38, 39, 40
                        #  ,25,35
                         ]
        organizational_owners_ls = [1, 3, 25
                                    ,34, 35, 38
                                    ,39, 40, 41
                                    ,42, 43, 44]
        list_41 = ['O20030909000033', 'O20040510000046', 'O20040510000367' #NYU Hospitals
                    ,'O20040510000738', 'O20201026002996', 'O20230906001425'
                    ,'O20151203002979' #Winfred Burke Rehab Center
                    ,'O20031107000200', 'O20031107000163', 'O20081112000297' #Catholic Health Syst
                    ,'O20071126000248', 'O20021009000006' #Albany Med
                ]
        ## Create the Hospital Enrollment Dataset
        ha_df = self._get_cms_data(self.hoa_base_url)

        # Format Dataset
        ha_df = (ha_df
                # Flagging Conditions to include
                .withColumn('Filt', sf.when(sf.col('ENROLLMENT ID').isin(list_41), sf.lit(1)).otherwise(sf.lit(0)))
                .withColumn('Filt', sf.when(sf.col('ROLE CODE - OWNER').cast(IntegerType()).isin(owner_code_ls)
                                        ,sf.lit(1))
                                        .otherwise(sf.col('Filt')))
                .withColumn('Filt', sf.when((sf.col('ROLE CODE - OWNER').cast(IntegerType()).isin(organizational_owners_ls)) &
                                            (sf.col('TYPE - OWNER') == sf.lit('O'))
                                        ,sf.lit(1))
                                        .otherwise(sf.col('Filt')))
                # Remove Lifepoint Rehab
                .withColumn('Filt', sf.when((sf.regexp(sf.col('ORGANIZATION NAME - OWNER'), sf.lit(r'^(?i).*lifepoint rehab.*$'))) |
                                            (sf.regexp(sf.col('ORGANIZATION NAME - OWNER'), sf.lit(r'^(?i).*lifepoint health.*$')))
                                            ,sf.lit(0))
                                            .otherwise(sf.col('Filt')))
                .filter(sf.col('Filt') == sf.lit(1))
            )

        return ha_df
