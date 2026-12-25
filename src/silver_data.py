## Imports
import re

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as sf


## Main Class
class SilverData(BronzeData):

    ## Attributes
    DATE_COLUMNS = ["incorporation_date", "reh_conversion_date"]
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


    def cast_types(self, df) -> DataFrame:
        """
        Cast yyyy-MM-dd text to DATE and Y/N flags to BOOLEAN (bad values become NULL, not errors).

        Parameters
        ----------
            df : pyspark dataframe
                The Pyspark dataframe to have fields casted to the correct types
        """

        ## Attributes - Creating a list of the bool flag columhns
        flags = [c for c in df.columns if (c.startswith("subgroup_") and not c.endswith("_text"))] + self.FLAG_COLUMNS_EXTRA

        # Starting the loop for casting dates and bools
        for c in self.DATE_COLUMNS:
            df = df.withColumn(c, sf.expr(f"try_cast({c} AS DATE)"))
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


        """
        # Creating windoiw function
        w = Window.partitionBy(*keys).orderBy(sf.col(order_col).desc())

        # Taking the unique rows
        return df.withColumn("_rn", sf.row_number().over(w)).where("_rn = 1").drop("_rn")
