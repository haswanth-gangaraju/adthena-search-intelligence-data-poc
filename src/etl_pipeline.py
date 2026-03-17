"""
Distributed ETL pipeline module for Adthena search intelligence data processing.

Simulates a Spark-compatible distributed ETL architecture:
- Data partitioning and parallel stage execution
- Schema validation and data quality gates
- Multi-tier storage (S3-style hot/warm/cold)
- Data lineage tracking
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Tuple


class DataTier(str, Enum):
    HOT = "hot"       # in-memory / fast SSD (last 24h)
    WARM = "warm"     # object storage (last 30d)
    COLD = "cold"     # archive (90d+)


class StageStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


class DataQualityResult(str, Enum):
    PASS = "pass"
    WARN = "warn"
    FAIL = "fail"


# ---------------------------------------------------------------------------
# Data partition (simulates Spark RDD/DataFrame partition)
# ---------------------------------------------------------------------------

@dataclass
class DataPartition:
    """A single partition of the distributed dataset."""
    partition_id: int
    records: List[Dict[str, Any]]
    source: str = "unknown"
    schema_version: str = "v1"

    @property
    def record_count(self) -> int:
        return len(self.records)

    def is_empty(self) -> bool:
        return len(self.records) == 0


@dataclass
class PartitionedDataset:
    """Simulates a Spark DataFrame / RDD: a collection of data partitions."""
    name: str
    partitions: List[DataPartition] = field(default_factory=list)

    def total_records(self) -> int:
        return sum(p.record_count for p in self.partitions)

    def all_records(self) -> List[Dict[str, Any]]:
        result = []
        for p in self.partitions:
            result.extend(p.records)
        return result

    def partition_count(self) -> int:
        return len(self.partitions)

    def filter(self, predicate: Callable[[Dict], bool]) -> "PartitionedDataset":
        """map(partition → filter records) — simulates Spark .filter()"""
        new_partitions = []
        for i, p in enumerate(self.partitions):
            filtered = [r for r in p.records if predicate(r)]
            new_partitions.append(DataPartition(i, filtered, p.source, p.schema_version))
        return PartitionedDataset(f"{self.name}_filtered", new_partitions)

    def map_records(self, transform: Callable[[Dict], Dict]) -> "PartitionedDataset":
        """Simulates Spark .map() — applies a transformation to every record."""
        new_partitions = []
        for i, p in enumerate(self.partitions):
            transformed = [transform(r) for r in p.records]
            new_partitions.append(DataPartition(i, transformed, p.source, p.schema_version))
        return PartitionedDataset(f"{self.name}_mapped", new_partitions)

    def repartition(self, num_partitions: int) -> "PartitionedDataset":
        """Simulates Spark .repartition() — redistributes records evenly."""
        all_recs = self.all_records()
        chunk_size = max(1, len(all_recs) // num_partitions)
        new_partitions = []
        for i in range(num_partitions):
            start = i * chunk_size
            end = start + chunk_size if i < num_partitions - 1 else len(all_recs)
            new_partitions.append(DataPartition(i, all_recs[start:end]))
        return PartitionedDataset(f"{self.name}_repartitioned", new_partitions)


# ---------------------------------------------------------------------------
# Schema validation
# ---------------------------------------------------------------------------

SEARCH_EVENT_REQUIRED_FIELDS = frozenset({"event_id", "keyword", "advertiser_id", "timestamp_ms"})
SEARCH_EVENT_OPTIONAL_FIELDS = frozenset({"position", "match_type", "cpc_gbp", "impression_url"})


def validate_search_event(record: Dict[str, Any]) -> Tuple[bool, List[str]]:
    """Validate a single search event record against the expected schema."""
    missing = [f for f in SEARCH_EVENT_REQUIRED_FIELDS if f not in record]
    return len(missing) == 0, missing


def validate_partition(partition: DataPartition) -> DataQualityResult:
    """Run schema validation across all records in a partition."""
    if partition.is_empty():
        return DataQualityResult.WARN

    invalid_count = sum(
        1 for r in partition.records if not validate_search_event(r)[0]
    )
    invalid_pct = invalid_count / len(partition.records) * 100

    if invalid_pct > 10.0:
        return DataQualityResult.FAIL
    if invalid_pct > 0.0:
        return DataQualityResult.WARN
    return DataQualityResult.PASS


# ---------------------------------------------------------------------------
# ETL Stage
# ---------------------------------------------------------------------------

@dataclass
class EtlStage:
    """A single stage in the distributed ETL pipeline."""
    name: str
    transform: Callable[[PartitionedDataset], PartitionedDataset]
    status: StageStatus = StageStatus.PENDING
    input_records: int = 0
    output_records: int = 0
    error_message: Optional[str] = None

    def execute(self, dataset: PartitionedDataset) -> PartitionedDataset:
        self.status = StageStatus.RUNNING
        self.input_records = dataset.total_records()
        try:
            result = self.transform(dataset)
            self.output_records = result.total_records()
            self.status = StageStatus.COMPLETED
            return result
        except Exception as e:
            self.status = StageStatus.FAILED
            self.error_message = str(e)
            raise

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "status": self.status.value,
            "input_records": self.input_records,
            "output_records": self.output_records,
            "error_message": self.error_message,
        }


# ---------------------------------------------------------------------------
# ETL Pipeline
# ---------------------------------------------------------------------------

class SearchIntelligencePipeline:
    """
    Multi-stage distributed ETL pipeline for Adthena search intelligence data.

    Simulates the Spark job architecture:
      ingest → validate → enrich → deduplicate → aggregate → store
    """

    def __init__(self) -> None:
        self._stages: List[EtlStage] = []
        self._lineage: List[Dict] = []
        self._storage: Dict[DataTier, List[Dict]] = {
            DataTier.HOT: [],
            DataTier.WARM: [],
            DataTier.COLD: [],
        }

    def add_stage(self, stage: EtlStage) -> None:
        self._stages.append(stage)

    def run(self, dataset: PartitionedDataset) -> PartitionedDataset:
        """Execute all stages sequentially (simulates Spark DAG execution)."""
        current = dataset
        for stage in self._stages:
            self._lineage.append({
                "stage": stage.name,
                "input_records": current.total_records(),
                "input_partitions": current.partition_count(),
            })
            current = stage.execute(current)
        return current

    def store(self, dataset: PartitionedDataset, tier: DataTier) -> None:
        """Write output to the appropriate storage tier (S3 hot/warm/cold)."""
        self._storage[tier].extend(dataset.all_records())

    def records_in_tier(self, tier: DataTier) -> int:
        return len(self._storage[tier])

    def failed_stages(self) -> List[EtlStage]:
        return [s for s in self._stages if s.status == StageStatus.FAILED]

    def pipeline_summary(self) -> dict:
        return {
            "total_stages": len(self._stages),
            "completed_stages": sum(1 for s in self._stages if s.status == StageStatus.COMPLETED),
            "failed_stages": len(self.failed_stages()),
            "total_records_stored": sum(len(v) for v in self._storage.values()),
            "lineage_entries": len(self._lineage),
        }


# ---------------------------------------------------------------------------
# Built-in stage transformations
# ---------------------------------------------------------------------------

def make_validation_stage() -> EtlStage:
    """Drop records failing schema validation (>10% invalid → FAIL)."""
    def _transform(ds: PartitionedDataset) -> PartitionedDataset:
        return ds.filter(lambda r: validate_search_event(r)[0])
    return EtlStage("schema_validation", _transform)


def make_enrichment_stage() -> EtlStage:
    """Add derived fields: keyword_length, is_branded."""
    def _transform(ds: PartitionedDataset) -> PartitionedDataset:
        def _enrich(r):
            out = dict(r)
            out["keyword_length"] = len(str(r.get("keyword", "")))
            out["is_branded"] = str(r.get("keyword", "")).lower().startswith("b_")
            return out
        return ds.map_records(_enrich)
    return EtlStage("enrichment", _transform)


def make_deduplication_stage() -> EtlStage:
    """Remove duplicate event_ids (simulates Redis-based deduplication)."""
    def _transform(ds: PartitionedDataset) -> PartitionedDataset:
        seen = set()
        def _dedup_partition(records):
            unique = []
            for r in records:
                eid = r.get("event_id")
                if eid not in seen:
                    seen.add(eid)
                    unique.append(r)
            return unique
        new_partitions = []
        for i, p in enumerate(ds.partitions):
            new_partitions.append(DataPartition(i, _dedup_partition(p.records), p.source))
        return PartitionedDataset(f"{ds.name}_deduped", new_partitions)
    return EtlStage("deduplication", _transform)


# ---------------------------------------------------------------------------
# Factory: sample dataset
# ---------------------------------------------------------------------------

def build_sample_search_dataset(num_partitions: int = 4) -> PartitionedDataset:
    """Return a sample partitioned dataset simulating Adthena search events."""
    all_records = [
        {"event_id": "E001", "keyword": "insurance quotes", "advertiser_id": "ADV-A", "timestamp_ms": 1710000001, "position": 1, "cpc_gbp": 2.50},
        {"event_id": "E002", "keyword": "b_brand car insurance", "advertiser_id": "ADV-B", "timestamp_ms": 1710000002, "position": 2, "cpc_gbp": 1.80},
        {"event_id": "E003", "keyword": "compare car insurance", "advertiser_id": "ADV-A", "timestamp_ms": 1710000003, "position": 1, "cpc_gbp": 3.10},
        {"event_id": "E004", "keyword": "home insurance deals", "advertiser_id": "ADV-C", "timestamp_ms": 1710000004, "cpc_gbp": 1.20},
        {"event_id": "E005", "keyword": "life insurance online", "advertiser_id": "ADV-B", "timestamp_ms": 1710000005, "position": 3, "cpc_gbp": 0.90},
        {"event_id": "E006", "keyword": "van insurance uk", "advertiser_id": "ADV-A", "timestamp_ms": 1710000006, "position": 1, "cpc_gbp": 2.20},
        {"event_id": "E007", "keyword": "b_brand home insurance", "advertiser_id": "ADV-D", "timestamp_ms": 1710000007, "position": 2, "cpc_gbp": 1.55},
        {"event_id": "E008", "keyword": "cheap travel insurance", "advertiser_id": "ADV-C", "timestamp_ms": 1710000008, "cpc_gbp": 0.75},
        # Duplicate
        {"event_id": "E001", "keyword": "insurance quotes", "advertiser_id": "ADV-A", "timestamp_ms": 1710000009, "position": 1, "cpc_gbp": 2.50},
        # Invalid (missing required fields)
        {"event_id": "E009", "advertiser_id": "ADV-Z", "timestamp_ms": 1710000010},
    ]

    chunk = len(all_records) // num_partitions
    partitions = []
    for i in range(num_partitions):
        start = i * chunk
        end = start + chunk if i < num_partitions - 1 else len(all_records)
        partitions.append(DataPartition(i, all_records[start:end], source="adthena_crawler"))

    return PartitionedDataset("search_events", partitions)


def build_default_pipeline() -> SearchIntelligencePipeline:
    """Return the default 3-stage pipeline: validate → enrich → deduplicate."""
    pipeline = SearchIntelligencePipeline()
    pipeline.add_stage(make_validation_stage())
    pipeline.add_stage(make_enrichment_stage())
    pipeline.add_stage(make_deduplication_stage())
    return pipeline
