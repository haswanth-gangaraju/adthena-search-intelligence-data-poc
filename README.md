# adthena-search-intelligence-data-poc

A production-grade data engineering POC simulating Adthena's search intelligence data platform — distributed ETL pipelines, Kafka streaming, Redis deduplication, and data quality gates — built for the Senior Data Engineer interview.

## What This Demonstrates

| Skill | Implementation |
|---|---|
| Distributed ETL (Spark-style) | Partitioned dataset with map/filter/repartition operations |
| Schema validation | Field-level validation with data quality gates (PASS/WARN/FAIL) |
| Data enrichment | Feature derivation stage (keyword_length, is_branded) |
| Deduplication | Event-ID deduplication across partitions (Redis-pattern) |
| Kafka streaming | Consumer group offset tracking, event processing pipeline |
| Redis-style cache | LRU deduplication cache with hit-rate monitoring |
| Backpressure handling | Buffer-full detection with BACKPRESSURE status |
| Dead-letter queue | Invalid event routing to DLQ |
| Consumer lag | Per-topic-partition lag calculation and monitoring |
| TDD | 72 tests — all passing |

## Project Structure

```
src/
  etl_pipeline.py          # Distributed ETL: partitioning, stages, schema validation, storage tiers
  streaming_processor.py   # Kafka consumer: dedup cache, offset tracking, DLQ, backpressure
tests/
  test_etl_pipeline.py     # 40 tests
  test_streaming_processor.py  # 32 tests
```

## Running Tests

```bash
pip install pytest
pytest tests/ -v
```

**72 tests — all passing.**

## Key Concepts

### Distributed ETL Pipeline (Spark-compatible)

```
PartitionedDataset (N partitions)
    ↓ Stage 1: schema_validation (filter invalid records)
    ↓ Stage 2: enrichment (add keyword_length, is_branded)
    ↓ Stage 3: deduplication (remove duplicate event_ids)
    ↓ Store to S3 tier (HOT / WARM / COLD)
```

### Kafka Streaming Architecture

```
StreamEvent (topic, partition, offset, event_type)
    ↓ is_valid()? → NO → DLQ
    ↓ is_duplicate()? → YES → DEDUPLICATED (Redis cache)
    ↓ buffer_full? → YES → BACKPRESSURE
    ↓ → PROCESSED + offset committed
```

### Data Quality Gates

| Result | Condition |
|---|---|
| PASS | 0% invalid records |
| WARN | >0% but ≤10% invalid, or empty partition |
| FAIL | >10% invalid records |

### Storage Tier Strategy (AWS S3 lifecycle)

| Tier | Contents | Retention |
|---|---|---|
| HOT | Last 24h processed events | Fast SSD / in-memory |
| WARM | Last 30d | Object storage (S3 Standard) |
| COLD | 90d+ | Archive (S3 Glacier) |

## Author

Haswanth Gangaraju — [github.com/haswanth-gangaraju](https://github.com/haswanth-gangaraju)
