"""Spark and Delta tests for the Silver and Gold writers. Skipped without Java."""

import json
import shutil
from datetime import UTC, datetime, timedelta

import pytest

pytestmark = [
    pytest.mark.skipif(shutil.which("java") is None, reason="Spark needs Java"),
    pytest.mark.timeout(300),
]

# Start of the 5-minute window that closed most recently
WINDOW = datetime.fromtimestamp(datetime.now(UTC).timestamp() // 300 * 300 - 300, UTC)


@pytest.fixture(scope="module")
def spark():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def lake(tmp_path, monkeypatch):
    from spark.config import config as spark_config
    from storage.config import config as storage_config

    for layer in ("bronze", "silver", "gold", "dead_letter"):
        monkeypatch.setattr(spark_config, f"{layer}_path", str(tmp_path / layer))
        monkeypatch.setattr(storage_config, f"delta_{layer}_path", str(tmp_path / layer))
    return tmp_path


def event(event_id, user, event_type="page_view", minute=0, cart=0.0):
    time = WINDOW + timedelta(minutes=minute)
    return {
        "event_id": event_id,
        "event_time": time.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
        "user_id": user,
        "session_id": f"s-{user}",
        "event_type": event_type,
        "product_id": "Mug",
        "category": "home",
        "country": "Canada",
        "traffic_source": "direct",
        "device": "mobile",
        "cart_value": cart,
    }


def run_batch(spark, epoch_id, messages):
    from spark.streaming import foreach_batch_all

    rows = [
        ("k", m if isinstance(m, str) else json.dumps(m), "t", 0, i, datetime.now())
        for i, m in enumerate(messages)
    ]
    df = spark.createDataFrame(
        rows,
        "key string, value string, topic string, partition int, offset long, timestamp timestamp",
    )
    foreach_batch_all(df, epoch_id)


FIRST = [event("1", "ana"), event("2", "ben"), event("3", "ana", "add_to_cart", cart=40.0)]
SECOND = [event("4", "ana", minute=2), event("5", "ana", "purchase", minute=2, cart=40.0)]


def test_window_spanning_two_batches_is_one_row(spark, lake):
    run_batch(spark, 0, FIRST)
    run_batch(spark, 1, SECOND)

    rows = spark.read.format("delta").load(f"{lake}/gold/funnel_metrics").collect()
    assert len(rows) == 1
    assert rows[0].total_events == 5
    assert rows[0].unique_users == 2
    assert rows[0].total_revenue == 40.0


def test_later_batch_keeps_earlier_windows(spark, lake):
    run_batch(spark, 0, [event("1", "ana", minute=-10)])
    run_batch(spark, 1, FIRST)

    rows = spark.read.format("delta").load(f"{lake}/gold/funnel_metrics").collect()
    assert sorted(r.total_events for r in rows) == [1, 3]


def test_dead_letter_gets_only_bad_messages(spark, lake):
    run_batch(spark, 0, [*FIRST, "not json"])

    rows = spark.read.format("delta").load(f"{lake}/dead_letter").collect()
    assert [r.raw_value for r in rows] == ["not json"]
    assert spark.read.format("delta").load(f"{lake}/silver").count() == 3


def test_odd_event_times_do_not_block_the_batch(spark, lake):
    whole_second = event("1", "ana") | {"event_time": WINDOW.strftime("%Y-%m-%dT%H:%M:%SZ")}
    unreadable = event("2", "ben") | {"event_time": "yesterday"}
    run_batch(spark, 0, [whole_second, unreadable, event("3", "cat")])

    silver = spark.read.format("delta").load(f"{lake}/silver").collect()
    assert sorted(r.event_id for r in silver) == ["1", "3"]
    assert spark.read.format("delta").load(f"{lake}/dead_letter").count() == 1


def test_dashboard_numbers(spark, lake):
    from storage.queries import MetricsStore

    run_batch(spark, 0, FIRST)
    run_batch(spark, 1, SECOND)
    store = MetricsStore(db_path=":memory:")
    store.connect()

    if WINDOW.date() == datetime.now(UTC).date():
        metrics = store.get_live_metrics()
        assert metrics["active_users"] == 2
        assert metrics["active_sessions"] == 2
        assert metrics["total_events"] == 5
        assert metrics["today_revenue"] == 40.0
        assert metrics["today_conversion_rate"] == 100.0
        assert metrics["events_per_second"] == round(5 / 300, 2)

    products = store.get_top_products()
    assert len(products) == 1
    assert products.iloc[0]["revenue"] == 40.0
    assert len(store.get_traffic_timeseries()) == 1
    assert store.get_pipeline_health()["dead_letter_count"] == 0
    store.close()
