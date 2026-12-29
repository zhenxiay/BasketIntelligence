def get_spark():
    '''
    Create a Spark session for data processing.

    Install BasketIntelligence with the ``spark`` extra to use this function.
    '''
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise ImportError(
            "PySpark is required for Spark sessions. Install it with "
            "`pip install \"BasketIntelligence[spark]\"`."
        ) from exc

    spark = SparkSession \
            .builder \
            .appName("BasketIntelligence") \
            .getOrCreate()
    return spark
    