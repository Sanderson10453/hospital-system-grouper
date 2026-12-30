## Imports
from datetime import datetime
from typing import Literal

import networkx as nx
from pyspark.sql import DataFrame
from pyspark.sql import functions as sf
from pyspark.sql.types import DateType, IntegerType

from gold_formatters import GoldFormatters


## Main Class
class GoldNetworks(GoldFormatters):

    def __init__(self):
        ## Attributes
        self.NETWORK_KEY_1 = 'ASSOCIATE ID'
        self.NETWORK_KEY_1_ID = 'Assoc_Group_Id'

    ## Methods
    def associate_id_network(self, he_df : DataFrame, ha_df : DataFrame) -> DataFrame:
        """
        Well, we've reached the part this starts to get weird. We are using social networks
        to create ownership relationships. This method takes the hospital enrollment data and uses
        the associate ids to link together hospitals.

        Parameters
        ----------
            he_df : spark DataFrame
                The hospital enrollment dataset to start linking

        Returns
        -------
            ha_df_ids : pyspark GroupedData
                The all owners data with the associate id of the hospital enrollment data

        For more information see here
        https://www.feinberg.northwestern.edu/sites/ipham/news/Social-network-influence-in-public-health-and-how-to-map-it.html
        """
        ha_df_ids = (ha_df
                        .join(he_df.select('ASSOCIATE ID', 'Assoc_Group_Id')
                            ,how = 'inner'
                            ,on = 'ASSOCIATE ID')
                        .withColumn('Owner_Name_Code', sf.concat(sf.col('Owner_Name'), ' ', sf.col('ASSOCIATE ID - OWNER')))
                        .distinct()
                    )
        return ha_df_ids
