package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataCatalogKafkaOutboxRepository
    extends JpaRepository<CatalogKafkaOutboxJpaEntity, UUID> {
  List<CatalogKafkaOutboxJpaEntity> findByAggregateIdOrderByOccurredAtAscGroupSequenceAsc(
      UUID aggregateId);

  @Query(value = "SELECT slug, title, status FROM events WHERE id = :eventId", nativeQuery = true)
  List<Object[]> findEventMetadata(@Param("eventId") UUID eventId);

  @Query(
      value =
          "SELECT * FROM kafka_outbox_events "
              + "WHERE partition_key = :partitionKey "
              + "AND group_sequence > :afterSeq AND group_sequence <= :maxSeq "
              + "ORDER BY group_sequence ASC LIMIT :limit",
      nativeQuery = true)
  List<CatalogKafkaOutboxJpaEntity> findContiguousRange(
      @Param("partitionKey") String partitionKey,
      @Param("afterSeq") long afterSeq,
      @Param("maxSeq") long maxSeq,
      @Param("limit") int limit);

  @Modifying
  @Query(
      value =
          "UPDATE kafka_outbox_events SET published_at = :now "
              + "WHERE partition_key = :partitionKey AND group_sequence <= :upToSeq "
              + "AND published_at IS NULL",
      nativeQuery = true)
  int markPublishedUpTo(
      @Param("partitionKey") String partitionKey,
      @Param("upToSeq") long upToSeq,
      @Param("now") Instant now);

  @Modifying
  @Query(
      value =
          "DELETE FROM kafka_outbox_events WHERE occurred_at < :cutoff AND published_at IS NOT NULL",
      nativeQuery = true)
  int pruneRelayedBefore(@Param("cutoff") Instant cutoff);

  @Modifying
  @Query(value = "DELETE FROM kafka_outbox_events WHERE occurred_at < :cutoff", nativeQuery = true)
  int pruneCdcBefore(@Param("cutoff") Instant cutoff);
}
