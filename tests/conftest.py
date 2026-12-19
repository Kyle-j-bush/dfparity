import os

import pytest
from pyspark.sql import SparkSession

# DFPARITY_CONNECT=1 runs the suite over Spark Connect, which is what Unity
# Catalog shared clusters and serverless compute use.
CONNECT = os.environ.get("DFPARITY_CONNECT") == "1"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    wh = tmp_path_factory.mktemp("warehouse")
    b = SparkSession.builder.remote("local[2]") if CONNECT else SparkSession.builder.master("local[2]")
    s = (
        b.appName("dfparity-tests")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(wh))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    if not CONNECT:
        s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
