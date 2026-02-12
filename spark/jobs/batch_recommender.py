import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    row_number,
    sum as spark_sum,
    when,
)
from pyspark.sql.window import Window


def build_implicit_feedback(events: DataFrame) -> DataFrame:
    weighted = (
        events.withColumn(
            "event_weight",
            when(col("event_type") == "purchase", lit(5))
            .when(col("event_type") == "add_to_cart", lit(4))
            .when(col("event_type") == "product_view", lit(3))
            .when(col("event_type") == "click", lit(2))
            .otherwise(lit(1)),
        )
        .select("user_id", "product_id", "event_weight")
        .groupBy("user_id", "product_id")
        .agg(spark_sum("event_weight").alias("rating"))
    )
    return weighted


def collaborative_filter_recommendations(interactions: DataFrame, top_n: int = 10) -> DataFrame:
    user_item = interactions.select("user_id", "product_id", "rating")

    item_pairs = (
        user_item.alias("left")
        .join(user_item.alias("right"), on="user_id", how="inner")
        .where(col("left.product_id") < col("right.product_id"))
        .select(
            col("left.product_id").alias("item_a"),
            col("right.product_id").alias("item_b"),
            (col("left.rating") * col("right.rating")).alias("pair_score"),
        )
    )

    similarity = (
        item_pairs.groupBy("item_a", "item_b")
        .agg(spark_sum("pair_score").alias("similarity"))
        .where(col("similarity") > 0)
    )

    similarity_count = similarity.count()
    if similarity_count == 0:
        popular = (
            interactions.groupBy("product_id")
            .agg(spark_sum("rating").alias("score"))
            .orderBy(col("score").desc())
            .limit(top_n)
        )
        users = interactions.select("user_id").distinct()
        fallback = users.crossJoin(popular)
        return fallback.select("user_id", "product_id", "score")

    directed_similarity = similarity.select(
        col("item_a").alias("source_item"),
        col("item_b").alias("target_item"),
        col("similarity"),
    ).unionByName(
        similarity.select(
            col("item_b").alias("source_item"),
            col("item_a").alias("target_item"),
            col("similarity"),
        )
    )

    candidate_scores = (
        user_item.alias("ui")
        .join(
            directed_similarity.alias("sim"),
            col("ui.product_id") == col("sim.source_item"),
            how="inner",
        )
        .select(
            col("ui.user_id").alias("user_id"),
            col("sim.target_item").alias("product_id"),
            (col("ui.rating") * col("sim.similarity")).alias("score"),
        )
        .groupBy("user_id", "product_id")
        .agg(spark_sum("score").alias("score"))
    )

    seen_items = user_item.select("user_id", "product_id").distinct()

    unseen_candidates = candidate_scores.join(
        seen_items,
        on=["user_id", "product_id"],
        how="left_anti",
    )

    rank_window = Window.partitionBy("user_id").orderBy(col("score").desc())
    top_cf = (
        unseen_candidates.withColumn("rank", row_number().over(rank_window))
        .where(col("rank") <= top_n)
        .drop("rank")
    )

    return top_cf


def run_graph_analysis(events: DataFrame, hdfs_uri: str, top_n: int = 10) -> None:
    user_item = events.select("user_id", "product_id").distinct()

    pair_edges = (
        user_item.alias("a")
        .join(user_item.alias("b"), col("a.product_id") == col("b.product_id"))
        .where(col("a.user_id") < col("b.user_id"))
        .groupBy(
            col("a.user_id").alias("src"),
            col("b.user_id").alias("dst"),
        )
        .count()
        .withColumnRenamed("count", "weight")
    )

    reverse_edges = pair_edges.select(
        col("dst").alias("src"),
        col("src").alias("dst"),
        col("weight"),
    )
    directed_edges = pair_edges.unionByName(reverse_edges)

    neighbor_products = (
        directed_edges.alias("e")
        .join(user_item.alias("ui"), col("e.dst") == col("ui.user_id"), how="inner")
        .select(
            col("e.src").alias("user_id"),
            col("ui.product_id").alias("product_id"),
            col("e.weight").alias("score"),
        )
        .groupBy("user_id", "product_id")
        .agg(spark_sum("score").alias("score"))
    )

    already_seen = user_item.withColumn("seen", lit(1))

    candidate_graph_recs = (
        neighbor_products.join(already_seen, on=["user_id", "product_id"], how="left")
        .where(col("seen").isNull())
        .drop("seen")
    )

    rank_window = Window.partitionBy("user_id").orderBy(col("score").desc())
    top_graph_recs = (
        candidate_graph_recs.withColumn("rank", row_number().over(rank_window))
        .where(col("rank") <= top_n)
        .drop("rank")
    )

    top_graph_recs.write.mode("overwrite").parquet(f"{hdfs_uri}/data/recommendations/graph")


def main() -> None:
    hdfs_uri = os.getenv("HDFS_URI", "hdfs://namenode:9000")

    spark = (
        SparkSession.builder.appName("realtime-intelligent-recommendation-batch-recommender")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    events = spark.read.parquet(f"{hdfs_uri}/data/curated/events")

    if events.rdd.isEmpty():
        raise RuntimeError(
            "No curated events found in HDFS. Run the streaming pipeline first to populate data."
        )

    interactions = build_implicit_feedback(events)

    if interactions.rdd.isEmpty():
        raise RuntimeError("No interactions available after preprocessing.")

    cf_recs = collaborative_filter_recommendations(interactions, top_n=10)
    cf_recs.write.mode("overwrite").parquet(f"{hdfs_uri}/data/recommendations/cf")

    run_graph_analysis(events, hdfs_uri, top_n=10)

    spark.stop()


if __name__ == "__main__":
    main()
