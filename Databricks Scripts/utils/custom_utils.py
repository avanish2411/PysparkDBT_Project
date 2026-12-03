from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import concat, row_number, desc, current_timestamp
from delta.tables import DeltaTable


class transformation:
    def dedup(self, df: DataFrame, dedup_cols: list, cdc: str):
        df = df.withColumn("dedupKey", concat(*dedup_cols))
        df = df.withColumn("dedupCounts", row_number().over(Window.partitionBy("dedupKey").orderBy(desc(cdc))))
        df = df.filter(df.dedupCounts == 1)
        df = df.drop("dedupKey", "dedupCounts")
        return df
    
    def process_timestamp(self,df):
        df = df.withColumn('process_timestamp', current_timestamp())
        return df
    
    def upsert(self, df: DataFrame,key_cols,table, cdc):
        merge_condition = " and ".join([f"t.{key} = s.{key}" for key in key_cols])
        dlt_obj = DeltaTable.forPath(spark, f"pysparkdbt_project.silver_tier.{table}")
        dlt_obj.alias("t").merge(
            df.alias("s"),
            merge_condition
        ).whenMatchedUpdateAll(condition=f"s.{cdc} >= t.{cdc}").whenNotMatchedInsertAll().execute()

        return 1
        