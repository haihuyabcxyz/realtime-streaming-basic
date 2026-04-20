
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

product_schema = StructType([
    StructField("product_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", IntegerType(), True),
    StructField("ram", IntegerType(), True),
    StructField("storage", IntegerType(), True),
    StructField("rating", DoubleType(), True),
])