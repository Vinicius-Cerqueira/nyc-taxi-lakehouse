"""Run src/sdp/pipeline.py on open-source declarative pipelines. spark-pipelines loads this file.

Spark 4.2 has the same API without expectations, Auto Loader and refresh policies. Supply the first two here:
a failed expectation raises an error, and a file stream reads the folder of one contract."""

import runpy

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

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


def without_policy(refresh_policy=None, **options):
    """Open-source Spark recomputes every view."""
    return materialized_view(**options)


class FileStream:
    """Answer the cloudFiles options that the pipeline uses."""

    def __init__(self, reader):
        self.reader = reader

    def option(self, key, value):
        if key == "rescuedDataColumn":
            self.rescued = value
        return self

    def schema(self, ddl):
        self.reader = self.reader.schema(ddl)
        return self

    def load(self, pattern):
        # Keep the glob. Each new version arrives in a folder of its own.
        return self.reader.parquet(pattern).withColumn(self.rescued, F.lit(None).cast("string"))


dp.expect_all_or_fail = expect_all_or_fail
materialized_view, dp.materialized_view = dp.materialized_view, without_policy
reader = type(spark.readStream)
original_format = reader.format
reader.format = lambda self, name: FileStream(self) if name == "cloudFiles" else original_format(self, name)
runpy.run_path(spark.conf.get("taxi.root") + "/src/sdp/pipeline.py")
