## Imports
from datetime import datetime
from typing import Literal

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as sf
from pyspark.sql.types import DateType, IntegerType

from silver_data import SilverData


## Main Class
class GoldFormatters(SilverData):

    ## Attributes
    CMS_TYPE = Literal["OWNERS", "ENROLLMENTS", "ADDITIONAL_ADDRESS", "ADDITIONAL_NPI"]

    def __init__(self):
        super().__init__()
        self.OWNER_CODES = [1, 3, 34
                         ,38, 39, 40
                        #  ,25,35
                         ]
        self.ORG_OWNERS = [1, 3, 25
                                    ,34, 35, 38
                                    ,39, 40, 41
                                    ,42, 43, 44]
        self.LIST_41 = ['O20030909000033', 'O20040510000046', 'O20040510000367' #NYU Hospitals
                        ,'O20040510000738', 'O20201026002996', 'O20230906001425'
                        ,'O20151203002979' #Winfred Burke Rehab Center
                        ,'O20031107000200', 'O20031107000163', 'O20081112000297' #Catholic Health Syst
                        ,'O20071126000248', 'O20021009000006' #Albany Med
                    ]


    ## Helpers
    def _create_group_id(self, df : DataFrame, grp_col : Column, output_name : str) -> DataFrame:
        """
        This helper creates a group id as a column on a dataframe

        Parameters
        ----------
            df : pyspark Dataframe
                The dataframe you want to add the group id to

            grp_col : a pyspark column
                The column to have a group ID made over

            output_name : str
                What you want to call the new id

        Returns
        -------
            df : a pyspark DataFrame with a group id for the given col
        """

        # Creating window function
        w = Window.orderBy(grp_col)

        # Create the group id
        return df.withColumn('assoc_group_id', sf.dense_rank().over(w))

    def _empty_string_to_null(self, df: DataFrame, fix_col : Column) -> DataFrame:
        """
        This helper turns empty string values to nulls

        Parameters
        ----------
            df : pyspark Dataframe
                The dataframe you want to cleanup the empty strings

            fix_col : a pyspark column
                The column to clean up the empty strings

        Returns
        -------
            df : a pyspark DataFrame with cleaned up strings for the given col
        """
        return df.withColumn(f'{fix_col}', sf.when(sf.col(f'{fix_col}').isNull(), sf.lit(None)).otherwise(sf.col(f'{fix_col}')))

    def _filter_specific_owners(self, df : DataFrame) -> DataFrame:
        """
        This helper filters the hospital all owners dataset to remove specific problematic owners

        Parameters
        ----------
            df : spark DataFrame
                The all owners dataframe to be filtered

        Returns
        -------
            df_filt : spark DataFrame
                The all owners dataframe filtered down of these specific owners
        """
        ## Attributes
        owner_field = sf.col('associate_id_owner')
        enrollment_field = sf.col('enrollment_id')
        associate_date_field = sf.expr('try_cast(association_date_owner as DATE')

        # Just straight up drop these associate ids
        drop_owners = ['8426452194', '2264795889' # Removing person who links Guthrie and Oneida Systems;  Lawrence Memorial and UF Shands;
                        ,'1759295363', '7618165382' # SUNY Upstate; Beth Israel Lahey and Lawrence General
                        ,'8628213717', '8123240827'   # Cleveland Clinic and Encompass Health, who are affiliated;
                        ,'2668464538'   # Wyoming County and Niagra Falls Memorial, via Mark Wright
                        ]

        # Remove them when they're paired
        drop_pairs = [('0446597454' , 'O20130320000202'), ('1850203555', 'O20130320000202')    # Cleveland Clinic and Encompass Health, who are affiliated
                        ,('7012976152', 'O20030826000035'), ('2860523180', 'O20070928000757')  # Encompass Health and Heritage Valley, who have a joint venture; Encompass Health and Geisinger, who have a joint venture
                        ,('8729996608', 'O20220415000468'), ('9335672146', 'O20220415000468')  # Encompass Health and Lee Health, who have a joint venture
                        ,('0648624288', 'O20030102000006'), ('8022399260', 'O20150317000385')  # Encompass Health and UMass - they have a joint venture (80% to Encompass); Removing link between ConeMaugh and Tampa
                        ,('8022399260', 'O20150227000818'), ('9830564046', 'O20050614000133')   # Removing link between ConeMaugh and Tampa; AHN and Penn - joint Venture
                    ]

        ## Creating filter criteria
        remove_crit = (
                        sf.col(sf.col('title_owner').rlike('(?i).*secretary.*')) |  # Trying to get rid of George H Brunner
                        owner_field.isin(drop_owners) |
                        (owner_field.isin('8325958515', '8426962465') & (associate_date_field == '2009-11-01')) | # Removing UPMC from Encompass
                        ((owner_field == '9830564046') & (associate_date_field < '2024-01-01')) # Removing link between Trinity and Holy Redeemer
                    )

        # Adding to criteria
        for oid, eid in drop_pairs:
            remove_crit = remove_crit | ((enrollment_field == oid) & (owner_field == eid))

        return df.filter(~sf.coalesce(remove_crit, sf.lit(False)))


    def _filter_owners_data(self, df) -> DataFrame:
        """
        This method filters the hospital all owners dataset to remove:
                - Specific problematic owners
                - A lot of Rehab facilities that are co-owned

        and include:
                - Noteworthy Hospitals that would be filtered out

        Parameters
        ----------
            df : spark DataFrame
                The all owners dataframe to be filtered

        Returns
        -------
            df_filt : spark DataFrame
                The all owners dataframe filtered down
        """
        df_filt = (df
                    .withColumn('Filt', sf.when(sf.col('enrollment_id').isin(self.LIST_41), sf.lit(1)).otherwise(sf.lit(0)))
                    .withColumn('Filt', sf.when(sf.col('role_code_owner').cast(IntegerType()).isin(self.OWNER_CODES)
                                            ,sf.lit(1))
                                            .otherwise(sf.col('Filt')))
                    .withColumn('Filt', sf.when((sf.col('role_code_owner').cast(IntegerType()).isin(self.ORG_OWNERS)) &
                                                (sf.col('type_owner') == sf.lit('O'))
                                            ,sf.lit(1))
                                            .otherwise(sf.col('Filt')))
                    # Remove Lifepoint Rehab
                    .withColumn('Filt', sf.when((sf.regexp(sf.col('organization_name_owner'), sf.lit(r'^(?i).*lifepoint rehab.*$'))) |
                                                (sf.regexp(sf.col('organization_name_owner'), sf.lit(r'^(?i).*lifepoint health.*$')))
                                                ,sf.lit(0))
                                                .otherwise(sf.col('Filt')))
                    .filter(sf.col('Filt') == sf.lit(1))
                    .drop('Filt')
                    )

        # Specific owner filtering
        return self._filter_specific_owners(df_filt)


    def clean_cms_data(self, df, data_source : CMS_TYPE):
        """
        Filter the CMS Enrollments and All Owners datasets.

        Parameters
        ----------
            df : spark DataFrame
                The CMS data to be filtered

            data_source : 'OWNERS' | 'ENROLLMENTS'
                This will denote if the dataset to be filtered is:
                        - The Enrollment data : ENROLLMENTS
                        - The All Owners data : OWNERS
        """
        # Cleaning up the enrollments data
        if data_source == 'ENROLLMENTS':
            # Selecting the columns of interest
            df_filt = df.select("*").drop('provider_type_text')

            # Cleaning nulls
            df_filt = self._empty_string_to_null(df = df_filt, fix_col = 'doing_business_as_name')

            # Creating a group id for associate id
            df_filt = self._create_group_id(df = df_filt, grp_col = 'associate_id', output_name = 'assoc_group_id')

            return df_filt

        elif data_source == 'OWNERS':
            # Filtering
            df_filt = self._filter_owners_data(df)

            # Selecting columns
            df_filt = (df_filt
                        .select('enrollment_id', 'associate_id', 'organization_name'
                               , 'associate_id_owner', 'type_owner', 'role_code_owner'
                               ,'role_text_owner', 'first_name_owner', 'last_name_owner'
                               ,'organization_name_owner', 'doing_business_as_name_owner', 'percentage_ownership', 'state_owner')
                        .withColumn('owner_name', sf.concat(sf.col('first_name_owner'), sf.lit(' '), sf.col('last_name_owner')))
                        .distinct())
            return df_filt

        elif data_source == 'ADDITIONAL_ADDRESS':
            print('We will get to this - worthwhile filtering based on whats in the enrollment data')

        elif data_source == 'ADDITIONAL_NPI':
            print('We will get to this - worthwhile filtering based on whats in the hiso data')

        else:
            raise ValueError("Huh, that's not a proper value")
