"""Run src/sdp/pipeline.py on open-source declarative pipelines. spark-pipelines loads this file.

Spark 4.2 has the same API without expectations and without Auto Loader. Supply both here: a failed
expectation raises an error, and a file stream reads the folder of one version."""

import glob
import runpy

import pyarrow.parquet as pq
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.pandas.types import from_arrow_schema

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def expect_all_or_fail(expectations):
    def attach(query):
        def checked():
            rows = query()
            for name, rule in expectations.items():
                failure = F.raise_error(F.lit(f"failed expectation: {name}")).cast("boolean")
                rows = rows.where(F.when(F.expr(rule), F.lit(True)).otherwise(failure))
            return rows

        checked.__name__ = query.__name__
        return checked

    return attach


class FileStream:
    """Answer the cloudFiles options that the pipeline uses."""

    def __init__(self, reader):
        self.reader, self.pattern = reader, "*"

    def option(self, key, value):
        if key == "pathGlobFilter":
            self.pattern = value
        return self

    def load(self, directory):
        [path] = glob.glob(f"{directory}/{self.pattern}")
        schema = from_arrow_schema(pq.read_schema(path), prefer_timestamp_ntz=True)
        rows = self.reader.schema(schema).parquet(directory)
        # Open-source pipelines refuse to analyze a query while they declare it. The schema is known.
        rows._cached_schema = schema
        return rows


dp.expect_all_or_fail = expect_all_or_fail
reader = type(spark.readStream)
original_format = reader.format
reader.format = lambda self, name: FileStream(self) if name == "cloudFiles" else original_format(self, name)
runpy.run_path(spark.conf.get("taxi.root") + "/src/sdp/pipeline.py")
