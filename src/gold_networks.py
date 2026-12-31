## Imports
from datetime import datetime
from functools import reduce

import networkx as nx
from pyspark.sql import DataFrame
from pyspark.sql import functions as sf
from pyspark.sql.types import StringType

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

            ha_df : spark DataFrame
                The hospital all owners dataset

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

    def associate_id_owner_network(self, he_df : DataFrame, ha_df_ids : DataFrame) -> DataFrame:
        """
        This method makes our second networks, that are based on the associate Id and the owner code we created

        Parameter
        ---------
            he_df : spark DataFrame
                The hospital enrollment dataset to start linking

            ha_df : spark DataFrame
                The hospital all owners dataset

        Returns
        -------
            ha_network_df : spark DataFrame
                The hospital dataframe with the network ids
        """
        ## Attributes
        max_associate_id = ha_df_ids.agg(sf.max(sf.col('assoc_group_id'))).collect()[0][0]

        ## Creating a networkx edgelist
        ha_network = nx.from_pandas_edgelist(ha_df_ids.toPandas(), 'assoc_group_id', 'owner_name_code')
        ha_network_ls = list(nx.connected_components(ha_network))

        ## Creating the network map
        ha_network_map = reduce(lambda a,b: {**a, **b}, [dict.fromkeys(v,k) for k,v in enumerate(ha_network_ls)])
        ha_network_map = {str(k): (v + max_associate_id) for k, v in ha_network_map.items()} #Numeric ids were being seen as indexes  - Starting id last assoc group value

        # Creating the dataframe
        ha_network_df = self.spark.createDataFrame({'assoc_group_id' : list(ha_network_map.keys()),'HA Grouper' : list(ha_network_map.values())})

        # Formatting
        ha_network_df = ha_network_df.filter(sf.col('assoc_group_id').isNotNull()).filter(sf.trim(sf.col('assoc_group_id')).rlike('^[0-9]*$'))

        return ha_network_df
