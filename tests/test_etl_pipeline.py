"""Tests for etl_pipeline module."""
import pytest
from src.etl_pipeline import (
    DataPartition,
    DataQualityResult,
    DataTier,
    EtlStage,
    PartitionedDataset,
    SearchIntelligencePipeline,
    StageStatus,
    build_default_pipeline,
    build_sample_search_dataset,
    make_deduplication_stage,
    make_enrichment_stage,
    make_validation_stage,
    validate_partition,
    validate_search_event,
)


# ---------------------------------------------------------------------------
# validate_search_event
# ---------------------------------------------------------------------------

class TestValidateSearchEvent:
    def test_valid_event_passes(self):
        record = {"event_id": "E1", "keyword": "insurance", "advertiser_id": "A1", "timestamp_ms": 1234}
        valid, missing = validate_search_event(record)
        assert valid is True
        assert missing == []

    def test_missing_keyword_fails(self):
        record = {"event_id": "E1", "advertiser_id": "A1", "timestamp_ms": 1234}
        valid, missing = validate_search_event(record)
        assert valid is False
        assert "keyword" in missing

    def test_empty_record_fails(self):
        valid, missing = validate_search_event({})
        assert valid is False
        assert len(missing) == 4

    def test_optional_fields_not_required(self):
        record = {"event_id": "E1", "keyword": "k", "advertiser_id": "A1", "timestamp_ms": 1}
        valid, _ = validate_search_event(record)
        assert valid is True


# ---------------------------------------------------------------------------
# DataPartition & PartitionedDataset
# ---------------------------------------------------------------------------

class TestDataPartition:
    def test_record_count(self):
        p = DataPartition(0, [{"a": 1}, {"a": 2}])
        assert p.record_count == 2

    def test_is_empty_true(self):
        p = DataPartition(0, [])
        assert p.is_empty() is True

    def test_is_empty_false(self):
        p = DataPartition(0, [{"a": 1}])
        assert p.is_empty() is False


class TestPartitionedDataset:
    def _make_ds(self):
        p0 = DataPartition(0, [{"v": 1}, {"v": 2}, {"v": 3}])
        p1 = DataPartition(1, [{"v": 4}, {"v": 5}])
        return PartitionedDataset("test", [p0, p1])

    def test_total_records(self):
        ds = self._make_ds()
        assert ds.total_records() == 5

    def test_all_records(self):
        ds = self._make_ds()
        assert len(ds.all_records()) == 5

    def test_filter(self):
        ds = self._make_ds()
        filtered = ds.filter(lambda r: r["v"] > 2)
        assert filtered.total_records() == 3

    def test_map_records(self):
        ds = self._make_ds()
        mapped = ds.map_records(lambda r: {**r, "doubled": r["v"] * 2})
        for rec in mapped.all_records():
            assert rec["doubled"] == rec["v"] * 2

    def test_repartition(self):
        ds = self._make_ds()
        repartitioned = ds.repartition(3)
        assert repartitioned.partition_count() == 3
        assert repartitioned.total_records() == 5

    def test_partition_count(self):
        ds = self._make_ds()
        assert ds.partition_count() == 2


# ---------------------------------------------------------------------------
# validate_partition
# ---------------------------------------------------------------------------

class TestValidatePartition:
    def _valid_record(self, eid="E1"):
        return {"event_id": eid, "keyword": "k", "advertiser_id": "A1", "timestamp_ms": 1}

    def test_all_valid_returns_pass(self):
        p = DataPartition(0, [self._valid_record("E1"), self._valid_record("E2")])
        assert validate_partition(p) == DataQualityResult.PASS

    def test_empty_partition_returns_warn(self):
        p = DataPartition(0, [])
        assert validate_partition(p) == DataQualityResult.WARN

    def test_high_invalid_rate_returns_fail(self):
        # 11/12 invalid → >10%
        invalid = [{"event_id": f"X{i}"} for i in range(11)]  # missing keyword etc
        valid = [self._valid_record("GOOD")]
        p = DataPartition(0, invalid + valid)
        assert validate_partition(p) == DataQualityResult.FAIL

    def test_low_invalid_rate_returns_warn(self):
        # 1/20 invalid → <10% but >0%
        records = [self._valid_record(f"E{i}") for i in range(19)]
        records.append({"event_id": "BAD"})  # missing keyword, advertiser_id, timestamp_ms
        p = DataPartition(0, records)
        assert validate_partition(p) == DataQualityResult.WARN


# ---------------------------------------------------------------------------
# EtlStage
# ---------------------------------------------------------------------------

class TestEtlStage:
    def _make_ds(self, n=3):
        records = [{"event_id": f"E{i}", "keyword": f"k{i}", "advertiser_id": "A1", "timestamp_ms": i}
                   for i in range(n)]
        return PartitionedDataset("test", [DataPartition(0, records)])

    def test_stage_status_completed_on_success(self):
        stage = EtlStage("test_stage", lambda ds: ds)
        stage.execute(self._make_ds())
        assert stage.status == StageStatus.COMPLETED

    def test_stage_records_input_output(self):
        stage = EtlStage("test_stage", lambda ds: ds)
        stage.execute(self._make_ds(5))
        assert stage.input_records == 5
        assert stage.output_records == 5

    def test_stage_fails_on_exception(self):
        def bad_transform(ds):
            raise ValueError("intentional error")
        stage = EtlStage("bad_stage", bad_transform)
        with pytest.raises(ValueError):
            stage.execute(self._make_ds())
        assert stage.status == StageStatus.FAILED
        assert stage.error_message is not None

    def test_to_dict_has_status(self):
        stage = EtlStage("test", lambda ds: ds)
        stage.execute(self._make_ds())
        assert "status" in stage.to_dict()


# ---------------------------------------------------------------------------
# Built-in stages
# ---------------------------------------------------------------------------

class TestValidationStage:
    def _make_mixed_ds(self):
        valid = [{"event_id": "E1", "keyword": "k", "advertiser_id": "A1", "timestamp_ms": 1}]
        invalid = [{"event_id": "E2", "keyword": "k"}]  # missing advertiser_id, timestamp_ms
        return PartitionedDataset("mixed", [DataPartition(0, valid + invalid)])

    def test_removes_invalid_records(self):
        ds = self._make_mixed_ds()
        stage = make_validation_stage()
        result = stage.execute(ds)
        assert result.total_records() == 1

    def test_passes_all_valid(self):
        records = [{"event_id": f"E{i}", "keyword": f"k{i}", "advertiser_id": "A1", "timestamp_ms": i}
                   for i in range(5)]
        ds = PartitionedDataset("valid", [DataPartition(0, records)])
        stage = make_validation_stage()
        result = stage.execute(ds)
        assert result.total_records() == 5


class TestEnrichmentStage:
    def _make_ds(self):
        records = [
            {"event_id": "E1", "keyword": "b_brand insurance"},
            {"event_id": "E2", "keyword": "car insurance"},
        ]
        return PartitionedDataset("test", [DataPartition(0, records)])

    def test_adds_keyword_length(self):
        stage = make_enrichment_stage()
        result = stage.execute(self._make_ds())
        for r in result.all_records():
            assert "keyword_length" in r

    def test_is_branded_true_for_b_prefix(self):
        stage = make_enrichment_stage()
        result = stage.execute(self._make_ds())
        branded = [r for r in result.all_records() if r["event_id"] == "E1"]
        assert branded[0]["is_branded"] is True

    def test_is_branded_false_for_non_branded(self):
        stage = make_enrichment_stage()
        result = stage.execute(self._make_ds())
        non_branded = [r for r in result.all_records() if r["event_id"] == "E2"]
        assert non_branded[0]["is_branded"] is False


class TestDeduplicationStage:
    def _make_ds_with_dups(self):
        records = [
            {"event_id": "E1", "keyword": "k"},
            {"event_id": "E2", "keyword": "k"},
            {"event_id": "E1", "keyword": "k"},  # duplicate
        ]
        return PartitionedDataset("test", [DataPartition(0, records)])

    def test_removes_duplicates(self):
        stage = make_deduplication_stage()
        result = stage.execute(self._make_ds_with_dups())
        ids = [r["event_id"] for r in result.all_records()]
        assert ids.count("E1") == 1
        assert result.total_records() == 2

    def test_unique_records_unchanged(self):
        records = [{"event_id": f"E{i}"} for i in range(5)]
        ds = PartitionedDataset("test", [DataPartition(0, records)])
        stage = make_deduplication_stage()
        result = stage.execute(ds)
        assert result.total_records() == 5


# ---------------------------------------------------------------------------
# SearchIntelligencePipeline
# ---------------------------------------------------------------------------

class TestSearchIntelligencePipeline:
    def test_pipeline_runs_all_stages(self):
        pipeline = build_default_pipeline()
        ds = build_sample_search_dataset()
        pipeline.run(ds)
        summary = pipeline.pipeline_summary()
        assert summary["completed_stages"] == 3

    def test_pipeline_removes_invalid_records(self):
        pipeline = build_default_pipeline()
        ds = build_sample_search_dataset()
        result = pipeline.run(ds)
        for r in result.all_records():
            valid, _ = validate_search_event(r)
            assert valid

    def test_pipeline_deduplicates(self):
        pipeline = build_default_pipeline()
        ds = build_sample_search_dataset()
        result = pipeline.run(ds)
        ids = [r["event_id"] for r in result.all_records()]
        assert len(ids) == len(set(ids))

    def test_store_to_hot_tier(self):
        pipeline = build_default_pipeline()
        ds = build_sample_search_dataset()
        result = pipeline.run(ds)
        pipeline.store(result, DataTier.HOT)
        assert pipeline.records_in_tier(DataTier.HOT) > 0

    def test_no_failed_stages_on_valid_input(self):
        pipeline = build_default_pipeline()
        ds = build_sample_search_dataset()
        pipeline.run(ds)
        assert len(pipeline.failed_stages()) == 0

    def test_summary_keys(self):
        pipeline = build_default_pipeline()
        pipeline.run(build_sample_search_dataset())
        s = pipeline.pipeline_summary()
        for key in ("total_stages", "completed_stages", "failed_stages",
                    "total_records_stored", "lineage_entries"):
            assert key in s


# ---------------------------------------------------------------------------
# build_sample_search_dataset
# ---------------------------------------------------------------------------

class TestBuildSampleSearchDataset:
    def test_has_four_partitions(self):
        ds = build_sample_search_dataset(num_partitions=4)
        assert ds.partition_count() == 4

    def test_has_records(self):
        ds = build_sample_search_dataset()
        assert ds.total_records() > 0

    def test_has_duplicate(self):
        ds = build_sample_search_dataset()
        ids = [r["event_id"] for r in ds.all_records() if "event_id" in r]
        assert len(ids) > len(set(ids))

    def test_custom_partition_count(self):
        ds = build_sample_search_dataset(num_partitions=2)
        assert ds.partition_count() == 2
