"""
Streaming data processor for Adthena search intelligence.

Simulates Kafka consumer group + Redis-backed deduplication cache:
- Event ingestion with consumer group offset tracking
- Backpressure handling
- Redis-style LRU deduplication cache
- Consumer lag monitoring
- Dead-letter queue for failed events
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set


class EventType(str, Enum):
    IMPRESSION = "impression"
    CLICK = "click"
    CONVERSION = "conversion"
    BID_CHANGE = "bid_change"


class ProcessingStatus(str, Enum):
    PROCESSED = "processed"
    DEDUPLICATED = "deduplicated"
    INVALID = "invalid"
    DLQ = "dlq"            # dead-letter queue
    BACKPRESSURE = "backpressure"


# ---------------------------------------------------------------------------
# Kafka-style event
# ---------------------------------------------------------------------------

@dataclass
class StreamEvent:
    """A single event from a Kafka topic (simulated)."""
    event_id: str
    topic: str
    partition: int
    offset: int
    event_type: EventType
    payload: Dict[str, Any]
    timestamp_ms: int

    def is_valid(self) -> bool:
        return bool(self.event_id) and self.timestamp_ms > 0

    def to_dict(self) -> dict:
        return {
            "event_id": self.event_id,
            "topic": self.topic,
            "partition": self.partition,
            "offset": self.offset,
            "event_type": self.event_type.value,
            "timestamp_ms": self.timestamp_ms,
            "valid": self.is_valid(),
        }


# ---------------------------------------------------------------------------
# Redis-style LRU deduplication cache
# ---------------------------------------------------------------------------

class DeduplicationCache:
    """
    In-memory LRU cache simulating Redis SET with TTL-based expiry.

    Used to detect and discard duplicate Kafka events within a time window.
    """

    def __init__(self, max_size: int = 10_000) -> None:
        self._cache: Dict[str, int] = {}   # event_id → timestamp_ms
        self.max_size = max_size
        self._hits = 0
        self._misses = 0

    def is_duplicate(self, event_id: str) -> bool:
        if event_id in self._cache:
            self._hits += 1
            return True
        self._misses += 1
        return False

    def add(self, event_id: str, timestamp_ms: int) -> None:
        if len(self._cache) >= self.max_size:
            # Evict oldest entry (simulates LRU eviction)
            oldest = min(self._cache, key=self._cache.get)
            del self._cache[oldest]
        self._cache[event_id] = timestamp_ms

    def size(self) -> int:
        return len(self._cache)

    def hit_rate(self) -> float:
        total = self._hits + self._misses
        if total == 0:
            return 0.0
        return round(self._hits / total * 100, 1)

    def stats(self) -> dict:
        return {
            "size": self.size(),
            "max_size": self.max_size,
            "hits": self._hits,
            "misses": self._misses,
            "hit_rate_pct": self.hit_rate(),
        }


# ---------------------------------------------------------------------------
# Consumer group offset tracker
# ---------------------------------------------------------------------------

@dataclass
class ConsumerGroupOffset:
    """Tracks committed offsets per topic-partition (simulates Kafka consumer group)."""
    group_id: str
    _offsets: Dict[str, int] = field(default_factory=dict)  # "topic:partition" → offset

    def commit(self, topic: str, partition: int, offset: int) -> None:
        key = f"{topic}:{partition}"
        self._offsets[key] = max(self._offsets.get(key, -1), offset)

    def get_offset(self, topic: str, partition: int) -> int:
        return self._offsets.get(f"{topic}:{partition}", -1)

    def lag(self, topic: str, partition: int, latest_offset: int) -> int:
        committed = self.get_offset(topic, partition)
        if committed < 0:
            return latest_offset + 1
        return max(0, latest_offset - committed)

    def total_lag(self, topic_partition_latest: Dict[str, int]) -> int:
        """Sum of lag across all topic-partitions."""
        total = 0
        for key, latest in topic_partition_latest.items():
            topic, partition_str = key.rsplit(":", 1)
            total += self.lag(topic, int(partition_str), latest)
        return total


# ---------------------------------------------------------------------------
# Streaming processor
# ---------------------------------------------------------------------------

@dataclass
class ProcessingResult:
    event_id: str
    status: ProcessingStatus
    reason: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "event_id": self.event_id,
            "status": self.status.value,
            "reason": self.reason,
        }


class StreamingProcessor:
    """
    Kafka consumer group processor for Adthena search intelligence events.

    Responsibilities:
    - Consume events from multiple topic-partitions
    - Deduplicate via Redis-backed cache
    - Route invalid events to dead-letter queue
    - Apply backpressure when buffer is full
    - Track consumer lag per topic-partition
    """

    def __init__(
        self,
        group_id: str = "adthena_search_intelligence",
        max_buffer_size: int = 1000,
        dedup_cache_size: int = 10_000,
    ) -> None:
        self.group_id = group_id
        self.max_buffer_size = max_buffer_size
        self._dedup_cache = DeduplicationCache(dedup_cache_size)
        self._offsets = ConsumerGroupOffset(group_id)
        self._processed: List[StreamEvent] = []
        self._dlq: List[StreamEvent] = []
        self._results: List[ProcessingResult] = []
        self._backpressure_count = 0

    def process(self, event: StreamEvent) -> ProcessingResult:
        """Process a single event through the pipeline."""
        # Backpressure check
        if len(self._processed) >= self.max_buffer_size:
            self._backpressure_count += 1
            result = ProcessingResult(event.event_id, ProcessingStatus.BACKPRESSURE,
                                      "buffer full")
            self._results.append(result)
            return result

        # Validity check
        if not event.is_valid():
            self._dlq.append(event)
            result = ProcessingResult(event.event_id, ProcessingStatus.INVALID,
                                      "failed is_valid() check")
            self._results.append(result)
            return result

        # Deduplication
        if self._dedup_cache.is_duplicate(event.event_id):
            result = ProcessingResult(event.event_id, ProcessingStatus.DEDUPLICATED,
                                      "event_id already in dedup cache")
            self._results.append(result)
            return result

        # Process and commit offset
        self._dedup_cache.add(event.event_id, event.timestamp_ms)
        self._processed.append(event)
        self._offsets.commit(event.topic, event.partition, event.offset)
        result = ProcessingResult(event.event_id, ProcessingStatus.PROCESSED)
        self._results.append(result)
        return result

    def process_batch(self, events: List[StreamEvent]) -> List[ProcessingResult]:
        return [self.process(e) for e in events]

    def consumer_lag(self, latest_offsets: Dict[str, int]) -> int:
        return self._offsets.total_lag(latest_offsets)

    def processed_count(self) -> int:
        return len(self._processed)

    def dlq_count(self) -> int:
        return len(self._dlq)

    def events_by_type(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for event in self._processed:
            key = event.event_type.value
            counts[key] = counts.get(key, 0) + 1
        return counts

    def summary(self) -> dict:
        total = len(self._results)
        return {
            "total_received": total,
            "processed": self.processed_count(),
            "deduplicated": sum(1 for r in self._results if r.status == ProcessingStatus.DEDUPLICATED),
            "invalid_to_dlq": self.dlq_count(),
            "backpressure_dropped": self._backpressure_count,
            "dedup_cache": self._dedup_cache.stats(),
        }


# ---------------------------------------------------------------------------
# Factory helpers
# ---------------------------------------------------------------------------

def build_sample_events() -> List[StreamEvent]:
    """Return a representative batch of 15 search intelligence stream events."""
    return [
        StreamEvent("SE001", "adthena.impressions", 0, 100, EventType.IMPRESSION,
                    {"keyword": "car insurance", "advertiser": "ADV-A"}, 1710000001000),
        StreamEvent("SE002", "adthena.impressions", 0, 101, EventType.IMPRESSION,
                    {"keyword": "van insurance", "advertiser": "ADV-B"}, 1710000002000),
        StreamEvent("SE003", "adthena.clicks", 1, 50, EventType.CLICK,
                    {"keyword": "compare insurance", "cpc": 2.50}, 1710000003000),
        StreamEvent("SE004", "adthena.impressions", 0, 102, EventType.IMPRESSION,
                    {"keyword": "life insurance", "advertiser": "ADV-C"}, 1710000004000),
        StreamEvent("SE005", "adthena.bid_changes", 2, 10, EventType.BID_CHANGE,
                    {"advertiser": "ADV-A", "old_bid": 1.20, "new_bid": 1.50}, 1710000005000),
        # Duplicate
        StreamEvent("SE001", "adthena.impressions", 0, 103, EventType.IMPRESSION,
                    {"keyword": "car insurance", "advertiser": "ADV-A"}, 1710000006000),
        StreamEvent("SE006", "adthena.conversions", 1, 51, EventType.CONVERSION,
                    {"keyword": "home insurance", "revenue": 45.00}, 1710000007000),
        StreamEvent("SE007", "adthena.impressions", 0, 104, EventType.IMPRESSION,
                    {"keyword": "travel insurance", "advertiser": "ADV-D"}, 1710000008000),
        StreamEvent("SE008", "adthena.clicks", 1, 52, EventType.CLICK,
                    {"keyword": "pet insurance", "cpc": 1.10}, 1710000009000),
        # Invalid (empty event_id)
        StreamEvent("", "adthena.impressions", 0, 105, EventType.IMPRESSION,
                    {"keyword": "broken event"}, 0),
        StreamEvent("SE009", "adthena.impressions", 2, 11, EventType.IMPRESSION,
                    {"keyword": "business insurance", "advertiser": "ADV-E"}, 1710000011000),
        StreamEvent("SE010", "adthena.bid_changes", 2, 12, EventType.BID_CHANGE,
                    {"advertiser": "ADV-B", "old_bid": 0.90, "new_bid": 1.00}, 1710000012000),
        # Another duplicate
        StreamEvent("SE003", "adthena.clicks", 1, 53, EventType.CLICK,
                    {"keyword": "compare insurance", "cpc": 2.50}, 1710000013000),
        StreamEvent("SE011", "adthena.impressions", 0, 106, EventType.IMPRESSION,
                    {"keyword": "landlord insurance", "advertiser": "ADV-C"}, 1710000014000),
        StreamEvent("SE012", "adthena.conversions", 1, 54, EventType.CONVERSION,
                    {"keyword": "car insurance", "revenue": 120.00}, 1710000015000),
    ]
