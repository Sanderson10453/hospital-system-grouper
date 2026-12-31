## Imports
import re
from typing import Literal

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as sf

from bronze_data import BronzeData


## Main Class
class SilverData(BronzeData):

    ## Attributes
    CMS_TYPE = Literal["OWNERS", "ENROLLMENTS", "ADDITIONAL_ADDRESS", "ADDITIONAL_NPI"]
    DATE_COLUMNS_HE = ["incorporation_date", "reh_conversion_date"]
    DATE_COLUMNS_HA = ["association_date_owner"]
    FLAG_COLUMNS_EXTRA = ["multiple_npi_flag", "reh_conversion_flag"]  # plus every subgroup_* Y/N column

    ## Helper Methods
    @staticmethod
    def to_snake(name: str) -> str:
        """
        Changes names from having spaces or other special characters to
        snake case.

        For Example: 'SUBGROUP - ACUTE CARE' -> 'subgroup_acute_care'.
        """
        return re.sub(r"[^0-9a-z]+", "_", name.strip().lower()).strip("_")


    def _clean_column_names(self, df) -> DataFrame:
        """
        Rename all columns to snake_case, keeping the leading underscore on lineage columns.

        Parameters
        ----------
            df : pyspark dataframe
                The Pyspark dataframe to have its columns cleaned-up
        """
        return df.toDF(*[("_" + self.to_snake(c)) if c.startswith("_") else self.to_snake(c) for c in df.columns])


    def _trim_strings(self, df) -> DataFrame:
        """
        Trim every string column and turn empty strings into NULL.

        Parameters
        ----------
            df : pyspark dataframe
                The Pyspark dataframe to have string fields trimmed
        """
        return df.select([
            sf.when(sf.trim(sf.col(c)) == "", None).otherwise(sf.trim(sf.col(c))).alias(c) if t == "string" else sf.col(c)
            for c, t in df.dtypes
        ])

    def _col_index(self, df : DataFrame, start_col : str, end_col : str) -> list:
        """
        This helper will return a list of columns from the start to end column (excl. last col)

        Parameters
        ----------
            df : spark dataframe
                The dataframe to construct the column list from

            start_col : str
                The first column in the column list

            end_col : str
                The column after the last column you want to include

        Returns
        -------
            col_ls : list
                A list of the columns of interest
        """
        cols = df.columns
        return cols[cols.index(start_col) : cols.index(end_col)]

    def cast_types(self, df, data_source : CMS_TYPE) -> DataFrame:
        """
        Cast yyyy-MM-dd text to DATE and Y/N flags to BOOLEAN (bad values become NULL, not errors).

        Parameters
        ----------
            df : pyspark dataframe
                The Pyspark dataframe to have fields casted to the correct types
        """
        # Starting the loop for casting dates and bools
        if data_source == "ENROLLMENTS":
            # Flag cols that will be cast to bools
            flags = [c for c in df.columns if (c.startswith("subgroup_") and not c.endswith("_text"))] + self.FLAG_COLUMNS_EXTRA

            for c in self.DATE_COLUMNS_HE:
                df = df.withColumn(c, sf.expr(f"try_cast({c} AS DATE)"))

        elif data_source == "OWNERS":
            # Flag cols that will be cast to bools
            flags = self._col_index(df, 'created_for_acquisition_owner', '_ingested_at')

            for c in self.DATE_COLUMNS_HA:
                df = df.withColumn(c, sf.expr(f"try_cast({c} AS DATE)"))

        elif data_source in ("ADDITIONAL_ADDRESS", "ADDITIONAL_NPI"):
            return df

        for c in flags:
            df = df.withColumn(c, sf.when(sf.col(c) == "Y", True).when(sf.col(c) == "N", False))

        return df


    def fix_zip(self, df, zip_col: str, state_col: str, fix_states: list) -> DataFrame:
        """
        Strip non-digits; for fix_states left-pad to 5 (ZIP) or 9 (ZIP+4) digits. Adds zip5 and zip_plus4.

        Parameters
        ----------
            df : pyspark dataframe
                The Pyspark dataframe to have fields casted to the correct types

            zip_col : str
                The column in the dataframe with zip codes

            state_col : str
                The column of the dataframe that has State nom

            fix_states : list
                The list of states with zips starting with a 0, and needing padding
        """

        ## Attributes
        digits = sf.regexp_replace(sf.col(zip_col), r"[^0-9]", "")
        padded = sf.when(sf.length(digits) <= 5, sf.lpad(digits, 5, "0")).otherwise(sf.lpad(digits, 9, "0"))

        # Padding the zip codes
        df = df.withColumn(zip_col, sf.when(sf.col(state_col).isin(fix_states), padded).otherwise(digits))

        # Returning 5 and 9 digit zips
        return (df.withColumn("zip5", sf.substring(zip_col, 1, 5))
                  .withColumn("zip_plus4", sf.when(sf.length(zip_col) == 9,
                                                  sf.concat_ws("-", sf.substring(zip_col, 1, 5), sf.substring(zip_col, 6, 4)))))


    def dedupe(self, df, keys: list, order_col: str = "_ingested_at") -> DataFrame:
        """
        Keep one row per business key (latest by order_col).

        Paramters
        ---------
            df : spark DataFrame
                The spark dataframe to dedupe

            keys : list
                The unique keys of the dataset

            order_col : str
                The column that lets us know the most recent values per unique Ids

        Returns
        -------
            df : spark DataFrame
                A deduplicated spark dataframe
        """
        # Creating window function
        w = Window.partitionBy(*keys).orderBy(sf.col(order_col).desc())

        # Taking the unique rows
        return df.withColumn("_rn", sf.row_number().over(w)).where("_rn = 1").drop("_rn")

    def build_silver(self, bronze_table : str, dataset_id : str, data_source : CMS_TYPE) -> DataFrame:
        """
        Builds the silver table for the input table.

        Parameters
        ----------
            bronze_table : str
                This is the name of the bronze table to be cast and formatted to a silver table

            dataset_id : str
                This is the dataset id of the bronze table

        Returns
        -------
            df : spark DataFrame
                The bronze dataset cast to a silver dataframe
        """
        # Creating the dataset
        df = self.spark.table(bronze_table).where(sf.col('_source_dataset_id') == dataset_id)

        ## Formatting
        # Trimming strings and changing columns to snake case
        df = self._trim_strings(self._clean_column_names(df))


        if data_source == "ENROLLMENTS":
            # Casting the data
            df = self.cast_types(df, data_source).withColumn("state", sf.upper("state")).where(sf.col("state").isin(self.KEEP_STATES))

            # Fixing short zip codes found in New England
            df = self.fix_zip(df, "zip_code", "state", self.ZIP_FIX_STATES)

            # Returning a unique dataset
            return self.dedupe(df, self.BUSINESS_KEY)

        elif data_source == "OWNERS":
            # Casting the data
            df = self.cast_types(df, data_source).withColumn("state_owner", sf.upper("state_owner")).where(sf.col("state_owner").isin(self.KEEP_STATES))

            # Fixing short zip codes found in New England
            df = self.fix_zip(df, 'zip_code_owner', 'state_owner', self.ZIP_FIX_STATES)

            # Returning a unique dataset
            unique_keys = self.BUSINESS_KEY
            unique_keys.extend(['associate_id', 'associate_id_owner'])

            return self.dedupe(df, unique_keys)

        elif data_source == "ADDITIONAL_ADDRESS":
            # Casting the data
            df = self.cast_types(df, data_source).withColumn("state", sf.upper("state")).where(sf.col("state").isin(self.KEEP_STATES))

            # Fixing short zip codes found in New England
            df = self.fix_zip(df, 'zip_code', 'state', self.ZIP_FIX_STATES)

            # Returning a unique dataset
            all_cols = self._col_index(df, 'address_line_1', '_ingested_at')
            unique_keys = self.BUSINESS_KEY
            unique_keys.extend(all_cols)

            return self.dedupe(df, unique_keys)

        elif data_source == "ADDITIONAL_NPI":
            # Returning a unique dataset
            unique_keys = self.BUSINESS_KEY
            unique_keys.extend(['NPI'])

            return self.dedupe(df, unique_keys)
