"""Tests for streaming_processor module."""
import pytest
from src.streaming_processor import (
    ConsumerGroupOffset,
    DeduplicationCache,
    EventType,
    ProcessingStatus,
    StreamEvent,
    StreamingProcessor,
    build_sample_events,
)


# ---------------------------------------------------------------------------
# StreamEvent
# ---------------------------------------------------------------------------

class TestStreamEvent:
    def _make_event(self, event_id="SE001", timestamp_ms=1000):
        return StreamEvent(event_id, "test.topic", 0, 1, EventType.IMPRESSION, {}, timestamp_ms)

    def test_valid_event(self):
        e = self._make_event("SE001", 1000)
        assert e.is_valid() is True

    def test_empty_event_id_invalid(self):
        e = self._make_event("", 1000)
        assert e.is_valid() is False

    def test_zero_timestamp_invalid(self):
        e = self._make_event("SE001", 0)
        assert e.is_valid() is False

    def test_to_dict_has_event_id(self):
        e = self._make_event()
        assert e.to_dict()["event_id"] == "SE001"

    def test_to_dict_status_is_string(self):
        e = self._make_event()
        assert e.to_dict()["event_type"] == "impression"


# ---------------------------------------------------------------------------
# DeduplicationCache
# ---------------------------------------------------------------------------

class TestDeduplicationCache:
    def test_new_event_not_duplicate(self):
        cache = DeduplicationCache()
        assert cache.is_duplicate("SE001") is False

    def test_after_add_is_duplicate(self):
        cache = DeduplicationCache()
        cache.add("SE001", 1000)
        assert cache.is_duplicate("SE001") is True

    def test_size_increments(self):
        cache = DeduplicationCache()
        cache.add("SE001", 1000)
        cache.add("SE002", 2000)
        assert cache.size() == 2

    def test_lru_eviction_at_max_size(self):
        cache = DeduplicationCache(max_size=2)
        cache.add("SE001", 1000)
        cache.add("SE002", 2000)
        cache.add("SE003", 3000)  # triggers eviction
        assert cache.size() == 2

    def test_hit_rate_calculation(self):
        cache = DeduplicationCache()
        cache.add("SE001", 1000)
        cache.is_duplicate("SE001")  # hit
        cache.is_duplicate("SE002")  # miss
        assert cache.hit_rate() == pytest.approx(50.0)

    def test_stats_has_keys(self):
        cache = DeduplicationCache()
        s = cache.stats()
        for key in ("size", "max_size", "hits", "misses", "hit_rate_pct"):
            assert key in s

    def test_empty_cache_zero_hit_rate(self):
        cache = DeduplicationCache()
        assert cache.hit_rate() == 0.0


# ---------------------------------------------------------------------------
# ConsumerGroupOffset
# ---------------------------------------------------------------------------

class TestConsumerGroupOffset:
    def test_initial_offset_is_negative(self):
        offsets = ConsumerGroupOffset("test_group")
        assert offsets.get_offset("topic", 0) == -1

    def test_commit_updates_offset(self):
        offsets = ConsumerGroupOffset("test_group")
        offsets.commit("topic", 0, 42)
        assert offsets.get_offset("topic", 0) == 42

    def test_commit_does_not_go_backwards(self):
        offsets = ConsumerGroupOffset("test_group")
        offsets.commit("topic", 0, 100)
        offsets.commit("topic", 0, 50)  # lower → ignored
        assert offsets.get_offset("topic", 0) == 100

    def test_lag_zero_when_up_to_date(self):
        offsets = ConsumerGroupOffset("g")
        offsets.commit("topic", 0, 99)
        assert offsets.lag("topic", 0, latest_offset=99) == 0

    def test_lag_positive_when_behind(self):
        offsets = ConsumerGroupOffset("g")
        offsets.commit("topic", 0, 90)
        assert offsets.lag("topic", 0, latest_offset=100) == 10

    def test_total_lag_sums_across_partitions(self):
        offsets = ConsumerGroupOffset("g")
        offsets.commit("topic", 0, 90)
        offsets.commit("topic", 1, 80)
        latest = {"topic:0": 100, "topic:1": 100}
        assert offsets.total_lag(latest) == 30


# ---------------------------------------------------------------------------
# StreamingProcessor
# ---------------------------------------------------------------------------

class TestStreamingProcessor:
    def _make_event(self, eid="SE001", timestamp_ms=1000):
        return StreamEvent(eid, "adthena.impressions", 0, 1, EventType.IMPRESSION, {}, timestamp_ms)

    def test_processes_valid_event(self):
        processor = StreamingProcessor()
        result = processor.process(self._make_event("SE001", 1000))
        assert result.status == ProcessingStatus.PROCESSED

    def test_deduplicates_second_occurrence(self):
        processor = StreamingProcessor()
        processor.process(self._make_event("SE001", 1000))
        result = processor.process(self._make_event("SE001", 2000))
        assert result.status == ProcessingStatus.DEDUPLICATED

    def test_invalid_event_goes_to_dlq(self):
        processor = StreamingProcessor()
        invalid = self._make_event("", 0)  # empty id, zero timestamp
        result = processor.process(invalid)
        assert result.status == ProcessingStatus.INVALID

    def test_backpressure_when_buffer_full(self):
        processor = StreamingProcessor(max_buffer_size=2)
        processor.process(self._make_event("SE001", 1000))
        processor.process(self._make_event("SE002", 2000))
        result = processor.process(self._make_event("SE003", 3000))
        assert result.status == ProcessingStatus.BACKPRESSURE

    def test_processed_count(self):
        processor = StreamingProcessor()
        events = [self._make_event(f"SE{i:03d}", i * 1000) for i in range(1, 6)]
        processor.process_batch(events)
        assert processor.processed_count() == 5

    def test_dlq_count(self):
        processor = StreamingProcessor()
        processor.process(self._make_event("", 0))
        assert processor.dlq_count() == 1

    def test_events_by_type(self):
        processor = StreamingProcessor()
        imp = StreamEvent("SE001", "t", 0, 1, EventType.IMPRESSION, {}, 1000)
        click = StreamEvent("SE002", "t", 0, 2, EventType.CLICK, {}, 2000)
        processor.process(imp)
        processor.process(click)
        by_type = processor.events_by_type()
        assert by_type.get("impression", 0) == 1
        assert by_type.get("click", 0) == 1

    def test_consumer_lag_zero_when_caught_up(self):
        processor = StreamingProcessor()
        event = StreamEvent("SE001", "adthena.impressions", 0, 99, EventType.IMPRESSION, {}, 1000)
        processor.process(event)
        lag = processor.consumer_lag({"adthena.impressions:0": 99})
        assert lag == 0

    def test_summary_keys(self):
        processor = StreamingProcessor()
        processor.process_batch(build_sample_events())
        s = processor.summary()
        for key in ("total_received", "processed", "deduplicated", "invalid_to_dlq",
                    "backpressure_dropped", "dedup_cache"):
            assert key in s

    def test_batch_processes_sample_events(self):
        processor = StreamingProcessor()
        results = processor.process_batch(build_sample_events())
        assert len(results) == 15

    def test_sample_events_have_duplicates_deduplicated(self):
        processor = StreamingProcessor()
        processor.process_batch(build_sample_events())
        summary = processor.summary()
        assert summary["deduplicated"] >= 2  # SE001 and SE003 are duplicated


# ---------------------------------------------------------------------------
# build_sample_events
# ---------------------------------------------------------------------------

class TestBuildSampleEvents:
    def test_returns_15_events(self):
        events = build_sample_events()
        assert len(events) == 15

    def test_has_duplicate_event_ids(self):
        events = build_sample_events()
        ids = [e.event_id for e in events]
        assert len(ids) > len(set(ids))

    def test_has_invalid_event(self):
        events = build_sample_events()
        assert any(not e.is_valid() for e in events)

    def test_has_multiple_event_types(self):
        events = build_sample_events()
        types = {e.event_type for e in events}
        assert len(types) > 1

    def test_all_valid_events_have_event_id(self):
        events = [e for e in build_sample_events() if e.is_valid()]
        assert all(bool(e.event_id) for e in events)
