from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window


BASE_DIR = Path(__file__).resolve().parent
SOURCE_DIR = BASE_DIR
PROCESSED_PATH = BASE_DIR / "data" / "processed" / "bookings_enriched"
RESULTS_DIR = BASE_DIR / "results"


def get_spark(app_name):
    return SparkSession.builder.appName(app_name).getOrCreate()


def prepare_data():
    spark = get_spark("hotel_prepare_data")

    bookings = spark.read.option("header", True).option("inferSchema", True).csv(
        str(SOURCE_DIR / "bookings.csv")
    )
    clients = spark.read.option("header", True).option("inferSchema", True).csv(
        str(SOURCE_DIR / "clients.csv")
    )
    meal_plans = spark.read.option("header", True).option("inferSchema", True).csv(
        str(SOURCE_DIR / "meal_plans.csv")
    )
    room_types = spark.read.option("header", True).option("inferSchema", True).csv(
        str(SOURCE_DIR / "room_types.csv")
    )

    enriched = (
        bookings.join(clients, "client_ID", "left")
        .join(meal_plans, "meal_plan_id", "left")
        .join(room_types, "room_type_id", "left")
        .withColumn("total_nights", F.col("weekend_nights") + F.col("week_nights"))
        .withColumn("booking_date", F.make_date("year", "month", "date"))
        .withColumn("checkin_date", F.expr("date_add(booking_date, lead_time)"))
        .withColumn("checkout_date", F.expr("date_add(checkin_date, total_nights)"))
        .withColumn("total_guests", F.col("n_adults") + F.col("n_children"))
        .withColumn(
            "meal_cost_per_night",
            F.col("n_adults") * F.col("price_per_adult")
            + F.col("n_children") * F.col("price_per_child"),
        )
        .withColumn(
            "total_revenue",
            (F.col("avg_room_price") + F.col("meal_cost_per_night")
             + F.col("car_parking_space")) * F.col("total_nights"),
        )
        .withColumn("is_canceled", F.when(F.col("status") == "Canceled", 1).otherwise(0))
        .withColumn(
            "is_not_canceled",
            F.when(F.col("status") == "Not_Canceled", 1).otherwise(0),
        )
        .withColumn("year_month", F.date_format("booking_date", "yyyy-MM"))
    )

    enriched.write.mode("overwrite").parquet(str(PROCESSED_PATH))
    spark.stop()


def _read_enriched(spark):
    return spark.read.parquet(str(PROCESSED_PATH))


def _write(dataframe, query_name, report_name):
    path = RESULTS_DIR / query_name / report_name
    dataframe.coalesce(1).write.mode("overwrite").option("header", True).csv(str(path))


def query_1_stay_duration():
    spark = get_spark("hotel_query_1")
    confirmed = _read_enriched(spark).filter(F.col("is_not_canceled") == 1)
    monthly = confirmed.groupBy("year", "month").agg(
        F.avg("total_nights").alias("avg_total_nights")
    )
    rolling_window = Window.partitionBy("year").orderBy("month").rowsBetween(-2, 0)
    monthly = monthly.withColumn(
        "rolling_avg_3_months", F.avg("avg_total_nights").over(rolling_window)
    )
    _write(monthly.orderBy("year", "month"), "query_1", "monthly_duration")

    extremes = monthly.agg(
        F.max("avg_total_nights").alias("max_avg_nights"),
        F.min("avg_total_nights").alias("min_avg_nights"),
    )
    max_months = monthly.join(
        extremes, monthly.avg_total_nights == extremes.max_avg_nights
    ).select("year", "month", "avg_total_nights").withColumn("result", F.lit("maximum"))
    min_months = monthly.join(
        extremes, monthly.avg_total_nights == extremes.min_avg_nights
    ).select("year", "month", "avg_total_nights").withColumn("result", F.lit("minimum"))
    _write(max_months.unionByName(min_months), "query_1", "duration_extremes")

    by_room = confirmed.groupBy("room_type").agg(
        F.avg("total_nights").alias("avg_total_nights"),
        F.count("ID").alias("bookings_count"),
    )
    _write(by_room.orderBy("room_type"), "query_1", "duration_by_room_type")
    spark.stop()


def query_2_cancellations_2025():
    spark = get_spark("hotel_query_2")
    result = (
        _read_enriched(spark)
        .filter(F.col("year") == 2025)
        .groupBy("month")
        .agg(
            F.count("ID").alias("total_bookings"),
            F.sum("is_canceled").alias("canceled_bookings"),
        )
        .withColumn("cancellation_percent", F.round(
            F.col("canceled_bookings") / F.col("total_bookings") * 100, 2
        ))
        .orderBy(F.desc("cancellation_percent"), F.asc("month"))
        .limit(3)
    )
    _write(result, "query_2", "top_3_cancellations_2025")
    spark.stop()


def query_3_lead_time():
    spark = get_spark("hotel_query_3")
    confirmed = _read_enriched(spark).filter(F.col("is_not_canceled") == 1)
    monthly = confirmed.groupBy("year", "month").agg(
        F.round(F.avg("lead_time"), 2).alias("avg_lead_time")
    )
    _write(monthly.orderBy("year", "month"), "query_3", "monthly_lead_time")

    by_segment = confirmed.groupBy("market_segment").agg(
        F.count("ID").alias("bookings_count"),
        F.round(F.avg("lead_time"), 2).alias("avg_lead_time"),
        F.min("lead_time").alias("min_lead_time"),
        F.max("lead_time").alias("max_lead_time"),
        F.expr("percentile_approx(lead_time, 0.5)").alias("median_lead_time"),
    )
    _write(by_segment.orderBy("market_segment"), "query_3", "lead_time_by_segment")
    spark.stop()


def query_4_revenue_pivot():
    spark = get_spark("hotel_query_4")
    confirmed = _read_enriched(spark).filter(F.col("is_not_canceled") == 1)
    monthly = confirmed.groupBy("year", "month").agg(
        F.round(F.avg("total_revenue"), 2).alias("avg_revenue")
    )
    _write(monthly.orderBy("year", "month"), "query_4", "monthly_avg_revenue")

    pivot = monthly.groupBy("year").pivot("month", list(range(1, 13))).agg(
        F.first("avg_revenue")
    )
    _write(pivot.orderBy("year"), "query_4", "revenue_pivot")
    spark.stop()


def query_5_repeated_guests():
    spark = get_spark("hotel_query_5")
    repeated = _read_enriched(spark).filter(
        (F.col("repeated_guest") == 1) & (F.col("is_not_canceled") == 1)
    )
    summary = repeated.agg(
        F.count("ID").alias("total_bookings"),
        F.round(F.sum("total_revenue"), 2).alias("total_revenue"),
        F.round(F.avg("total_revenue"), 2).alias("avg_revenue"),
        F.expr("percentile_approx(total_revenue, 0.5)").alias("median_revenue"),
    )
    _write(summary, "query_5", "repeated_guests_summary")

    total_revenue = repeated.agg(F.sum("total_revenue").alias("all_revenue"))
    top_five = repeated.orderBy(F.desc("total_revenue")).limit(5).select(
        "ID", "client_ID", "client_name", "total_revenue", "room_type", "booking_date"
    ).crossJoin(total_revenue).withColumn(
        "revenue_share_percent", F.round(F.col("total_revenue") / F.col("all_revenue") * 100, 2)
    ).drop("all_revenue")
    _write(top_five, "query_5", "top_5_bookings")
    spark.stop()


def query_6_daily_occupancy():
    spark = get_spark("hotel_query_6")
    enriched = _read_enriched(spark)
    dates_in_data = enriched.agg(
        F.min("checkin_date").alias("min_checkin_date"),
        F.max("checkout_date").alias("max_checkout_date"),
    )
    _write(dates_in_data, "query_6", "dates_in_source")

    calendar = spark.sql(
        "SELECT explode(sequence(to_date('2022-01-01'), to_date('2026-12-12'))) AS stay_date"
    )
    confirmed = enriched.filter(F.col("is_not_canceled") == 1).filter(
        F.col("total_nights") > 0
    )
    stays = confirmed.select(
        F.explode(F.sequence("checkin_date", F.date_sub("checkout_date", 1))).alias("stay_date"),
        "total_guests",
    )
    daily = calendar.join(
        stays.groupBy("stay_date").agg(F.sum("total_guests").alias("guests_count")),
        "stay_date", "left",
    ).fillna({"guests_count": 0}).withColumn(
        "occupancy_percent", F.round(F.col("guests_count") / F.lit(300) * 100, 2)
    )
    _write(daily.orderBy("stay_date"), "query_6", "daily_occupancy")

    summary = daily.agg(
        F.round(F.avg("guests_count"), 2).alias("avg_guests_per_day"),
        F.round(F.avg("occupancy_percent"), 2).alias("avg_occupancy_percent"),
        F.max("guests_count").alias("max_guests_count"),
        F.min("guests_count").alias("min_guests_count"),
        F.sum(F.when(F.col("guests_count") == 0, 1).otherwise(0)).alias("empty_days_count"),
    )
    _write(summary, "query_6", "occupancy_summary")
    _write(daily.orderBy(F.desc("guests_count"), "stay_date").limit(5), "query_6", "top_5_occupancy")
    _write(
        daily.filter(F.col("guests_count") > 0).orderBy("guests_count", "stay_date").limit(5),
        "query_6", "bottom_5_nonempty_occupancy",
    )
    spark.stop()


QUERY_OUTPUTS = {
    "query_1": ["monthly_duration", "duration_extremes", "duration_by_room_type"],
    "query_2": ["top_3_cancellations_2025"],
    "query_3": ["monthly_lead_time", "lead_time_by_segment"],
    "query_4": ["monthly_avg_revenue", "revenue_pivot"],
    "query_5": ["repeated_guests_summary", "top_5_bookings"],
    "query_6": ["dates_in_source", "daily_occupancy", "occupancy_summary", "top_5_occupancy", "bottom_5_nonempty_occupancy"],
}


def check_query_result(query_name):
    spark = get_spark("hotel_check_" + query_name)
    empty_reports = []
    for report_name in QUERY_OUTPUTS[query_name]:
        report_path = RESULTS_DIR / query_name / report_name
        if not report_path.exists():
            empty_reports.append(report_name)
            continue
        if spark.read.option("header", True).csv(str(report_path)).limit(1).count() == 0:
            empty_reports.append(report_name)
    spark.stop()
    if empty_reports:
        raise ValueError(
            f"{query_name} не вернул данные в отчётах: {', '.join(empty_reports)}"
        )
    print(f"{query_name}: все отчёты содержат данные.")
