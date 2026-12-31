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

    NETWORK_KEY_1 = 'associate_id'
    NETWORK_KEY_1_ID = 'assoc_group_id'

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
                        .join(he_df.select('associate_id', 'assoc_group_id')
                            ,how = 'inner'
                            ,on = 'associate_id')
                        .withColumn('owner_name_code', sf.concat(sf.col('owner_name'), sf.lit(' '), sf.col('associate_id_owner')))
                        .distinct()
                    )
        return ha_df_ids
