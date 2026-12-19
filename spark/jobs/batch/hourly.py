"""Spark transformations for canonical historical AQ. No Elasticsearch calls."""
from pyspark.sql import functions as F


def aggregate(frame):
    frame.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    if "is_simulated" in frame.columns:
        frame = frame.where(~F.col("is_simulated"))
    meta = F.struct("country", "city", "region", "lat", "lon")
    valid_meta = F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180)
    for field in ("station_id", "country", "city", "region"):
        valid_meta = valid_meta & (F.length(F.trim(field)) > 0)
    valid_meta = valid_meta & F.col("source").isin("openaq", "open_meteo") & F.col("event_time").isNotNull()
    fine, coarse = F.col("pm25"), F.col("pm10")
    observations = frame.select(
        "source", "station_id", F.date_trunc("hour", "event_time").alias("bucket"),
        meta.alias("meta"), F.when(valid_meta, 0).otherwise(1).alias("invalid"),
        F.when(fine.between(0, 1000), fine).alias("fine"),
        F.when((coarse >= 0) & (coarse < float("inf")), coarse).alias("coarse"))
    grouped = observations.groupBy("source", "station_id", "bucket").agg(
        F.min("meta").alias("metadata"), F.max("meta").alias("max_metadata"),
        F.max("invalid").alias("invalid"), F.count("*").alias("observations"),
        F.count("fine").alias("fine_count"), F.count("coarse").alias("coarse_count"),
        F.count(F.coalesce("fine", "coarse")).alias("usable"),
        F.sort_array(F.collect_list("fine")).alias("fine_values"),
        F.sort_array(F.collect_list("coarse")).alias("coarse_values"))

    def mean(field):
        # A fixed summation order makes replays independent of shuffle order.
        values = F.col(field)
        return F.when(F.size(values) > 0,
                      F.aggregate(values, F.lit(0.0), lambda acc, x: acc + x) / F.size(values))

    return grouped.select(
        "source", "station_id", F.date_format("bucket", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("hour_ts"),
        "metadata.*", "observations", "fine_count", "coarse_count", "usable",
        ((F.col("invalid") > 0) | (F.col("metadata") != F.col("max_metadata"))).alias("bad_metadata"),
        mean("fine_values").alias("pm25"), mean("coarse_values").alias("pm10"))


def validate(groups):
    if groups.where("bad_metadata").take(1):
        raise ValueError("invalid or inconsistent station metadata")
    if groups.groupBy("station_id").agg(F.countDistinct("source").alias("n")).where("n > 1").take(1):
        raise ValueError("cross-source station_id collision")
    # Grouping ensures uniqueness per source. The check above allows dropping source from the ID.
    stats = groups.agg(
        F.sum("observations").alias("input"), F.count("pm25").alias("eligible"),
        (F.count("*") - F.count("pm25")).alias("skipped_hours"),
        F.sum(F.col("observations") - F.col("fine_count")).alias("missing_or_invalid_pm25"),
        F.sum(F.col("observations") - F.col("coarse_count")).alias("missing_or_invalid_pm10"),
        F.sum(F.when(F.col("pm25").isNull(), F.col("observations"))
              .otherwise(F.col("observations") - F.col("usable"))).alias("skipped_observations")
    ).first().asDict()
    return {key:value or 0 for key, value in stats.items()}
