"""Train ALS on MovieLens 1M, evaluate RMSE, auto-tune if RMSE > 1.5.

Outputs:
  models/als_model           — full ALSModel
  models/user_factors        — Parquet (id INT, features ARRAY<FLOAT>)
  models/item_factors        — Parquet (id INT, features ARRAY<FLOAT>)
  models/training_metrics.txt — RMSE + chosen hyperparameters
"""
import sys
import shutil
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, split
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator

ROOT = Path(__file__).resolve().parents[1]
RATINGS_PATH = ROOT / "data" / "ml-1m" / "ratings.dat"
MODELS_DIR = ROOT / "models"

RMSE_THRESHOLD = 1.5
RANK_GRID = [10, 20, 50]


def load_ratings(spark: SparkSession):
    """Read MovieLens 1M's ratings.dat (`::`-separated) into a clean DataFrame."""
    raw_schema = StructType([StructField("line", StringType(), nullable=False)])
    raw = spark.read.schema(raw_schema).text(str(RATINGS_PATH))

    parts = raw.select(split(col("line"), "::").alias("p"))
    df = parts.selectExpr(
        "cast(p[0] as int) as user_id",
        "cast(p[1] as int) as item_id",
        "cast(p[2] as float) as rating",
        "cast(p[3] as long) as timestamp",
    )

    cleaned = df.filter(
        col("user_id").isNotNull()
        & col("item_id").isNotNull()
        & col("rating").isNotNull()
        & (col("rating") >= 1.0)
        & (col("rating") <= 5.0)
    )
    return cleaned


def train_and_eval(train_df, test_df, rank: int, reg_param: float, max_iter: int):
    als = ALS(
        rank=rank,
        maxIter=max_iter,
        regParam=reg_param,
        userCol="user_id",
        itemCol="item_id",
        ratingCol="rating",
        coldStartStrategy="drop",
        nonnegative=True,
        seed=42,
    )
    model = als.fit(train_df)
    predictions = model.transform(test_df)
    evaluator = RegressionEvaluator(
        metricName="rmse", labelCol="rating", predictionCol="prediction"
    )
    rmse = evaluator.evaluate(predictions)
    return model, rmse


def main() -> int:
    if not RATINGS_PATH.exists():
        print(f"ERROR: missing {RATINGS_PATH}. Run download_data.py first.", file=sys.stderr)
        return 1

    spark = (
        SparkSession.builder
        .appName("ALS-MovieLens-1M-train")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("Loading ratings ...")
    ratings = load_ratings(spark).cache()
    print(f"Total ratings: {ratings.count():,}")

    train_df, test_df = ratings.randomSplit([0.8, 0.2], seed=42)
    train_df.cache()
    test_df.cache()
    print(f"Train: {train_df.count():,}  Test: {test_df.count():,}")

    rank, reg_param, max_iter = 10, 0.1, 10
    print(f"\nBaseline ALS: rank={rank}, regParam={reg_param}, maxIter={max_iter}")
    model, rmse = train_and_eval(train_df, test_df, rank, reg_param, max_iter)
    print(f"Baseline RMSE = {rmse:.4f}")

    tuning_log = [f"baseline rank={rank} reg={reg_param} iter={max_iter} -> RMSE={rmse:.4f}"]

    if rmse > RMSE_THRESHOLD:
        print(f"\nRMSE > {RMSE_THRESHOLD}; tuning rank over {RANK_GRID}")
        best_model, best_rmse, best_rank = model, rmse, rank
        for trial_rank in RANK_GRID:
            if trial_rank == rank:
                continue
            trial_model, trial_rmse = train_and_eval(
                train_df, test_df, trial_rank, reg_param, max_iter
            )
            line = f"  rank={trial_rank} -> RMSE={trial_rmse:.4f}"
            print(line)
            tuning_log.append(line)
            if trial_rmse < best_rmse:
                best_model, best_rmse, best_rank = trial_model, trial_rmse, trial_rank
        model, rmse, rank = best_model, best_rmse, best_rank
        print(f"\nBest after tuning: rank={rank}, RMSE={rmse:.4f}")

    MODELS_DIR.mkdir(parents=True, exist_ok=True)

    for sub in ("als_model", "user_factors", "item_factors"):
        path = MODELS_DIR / sub
        if path.exists():
            shutil.rmtree(path)

    print("\nSaving model + factors ...")
    model.write().overwrite().save(str(MODELS_DIR / "als_model"))
    model.userFactors.write.mode("overwrite").parquet(str(MODELS_DIR / "user_factors"))
    model.itemFactors.write.mode("overwrite").parquet(str(MODELS_DIR / "item_factors"))

    metrics_path = MODELS_DIR / "training_metrics.txt"
    metrics_path.write_text(
        "\n".join(
            [
                f"final_rank={rank}",
                f"final_regParam={reg_param}",
                f"final_maxIter={max_iter}",
                f"final_rmse={rmse:.4f}",
                f"rmse_threshold={RMSE_THRESHOLD}",
                "tuning_log:",
                *tuning_log,
            ]
        )
        + "\n"
    )
    print(f"Metrics written to {metrics_path}")
    print(f"\nFinal RMSE: {rmse:.4f}   (target < {RMSE_THRESHOLD})")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
