"""Get lakehouse.medallion ready for a pipeline run: create it, or clear the last run.
 
SDP can't replace a table that already exists in Unity Catalog, so a rerun of the
pipeline starts by dropping the tables the previous run created.
"""
 
from common import spark
from pyspark.sql.types import StructType
import json
import sys

def create_empty_table(json_schema, delta_location):
  with open(json_schema, 'r') as f:
      schema_json = json.load(f)

  schema = StructType.fromJson(schema_json)

  session = spark()

  df = session.createDataFrame([], schema)
  df.show()

  df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(delta_location)
    
if __name__ == "__main__":
   schema_path, delta_location =  (sys.argv[1], sys.argv[2])
   print(f"creating empty table with schema {schema_path} at {delta_location}")
   create_empty_table(schema_path, delta_location)