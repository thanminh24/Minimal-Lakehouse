import os
from datetime import datetime
import logging
from pyspark.sql import SparkSession

# Set Hadoop configuration directory
os.environ["HADOOP_CONF_DIR"] = "/opt/lakehouse/project/conf"

# Set up logging
log_dir = "logs"
if not os.path.exists(log_dir):
    os.makedirs(log_dir)

log_file = os.path.join(log_dir, f"api_log_{datetime.now().strftime('%Y%m%d')}.log")
logging.basicConfig(
    filename=log_file,
    level=logging.DEBUG,  # Changed to DEBUG for more detailed logs
    format="%(asctime)s - %(levelname)s - %(message)s"
)

# Initialize Spark session
spark = SparkSession.builder \
          .remote("sc://192.0.2.13:15002") \
          .getOrCreate()

# Test the Spark session
spark.sql("SHOW tables from iceberg.default").show()