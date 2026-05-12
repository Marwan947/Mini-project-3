from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, StringType, LongType

RATING_EVENT_SCHEMA = StructType([
    StructField("user_id", IntegerType(), nullable=False),
    StructField("item_id", IntegerType(), nullable=False),
    StructField("rating", FloatType(), nullable=False),
    StructField("timestamp", StringType(), nullable=False),
    StructField("producer_emit_ms", LongType(), nullable=True),
])

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_RATINGS = "ratings"
TOPIC_RECOMMENDATIONS = "recommendations"
TOPIC_ALERTS = "alerts"

RANDOM_SEED = 42
TRAIN_FRACTION = 0.8
