package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;

/**
 * Authoritative Redis Cluster hash-tagged key space ensuring all keys belonging to a logical lane
 * reside in a single hash slot {@code {perf:<performanceId>:lane:<laneId>}}.
 */
public final class RedisLaneKeySpace {
  private RedisLaneKeySpace() {}

  public static String hashTag(LaneKey key) {
    return "{perf:" + key.performanceId() + ":lane:" + key.laneId() + "}";
  }

  public static String laneCountKey(UUID performanceId) {
    return "inv:perf:" + performanceId + ":lanes";
  }

  public static String meta(String tag) {
    return tag + ":meta";
  }

  public static String capacity(String tag) {
    return tag + ":stock:capacity";
  }

  public static String general(String tag) {
    return tag + ":stock:general";
  }

  public static String dedicated(String tag) {
    return tag + ":stock:dedicated";
  }

  public static String held(String tag) {
    return tag + ":stock:held";
  }

  public static String sold(String tag) {
    return tag + ":stock:sold";
  }

  public static String retired(String tag) {
    return tag + ":stock:retired";
  }

  public static String transit(String tag) {
    return tag + ":stock:transit";
  }

  public static String quota(String tag) {
    return tag + ":quota";
  }

  public static String allowance(String tag) {
    return tag + ":allowance";
  }

  public static String guard(String tag) {
    return tag + ":guard";
  }

  public static String permits(String tag) {
    return tag + ":permits";
  }

  public static String policies(String tag) {
    return tag + ":policies";
  }

  public static String offerCat(String tag) {
    return tag + ":offer_cat";
  }

  public static String idem(String tag) {
    return tag + ":idem";
  }

  public static String ops(String tag) {
    return tag + ":ops";
  }

  public static String reservations(String tag) {
    return tag + ":reservations";
  }

  public static String resDetail(String tag) {
    return tag + ":res_detail";
  }

  public static String outbox(String tag) {
    return tag + ":outbox";
  }

  public static String seqRes(String tag) {
    return tag + ":seq_res";
  }

  public static String allocTarget(String tag) {
    return tag + ":alloc_target";
  }

  public static String quotaTarget(String tag) {
    return tag + ":quota_target";
  }

  public static String[] allLaneKeys(String tag) {
    return new String[] {
      meta(tag),
      capacity(tag),
      general(tag),
      dedicated(tag),
      held(tag),
      sold(tag),
      retired(tag),
      transit(tag),
      quota(tag),
      allowance(tag),
      guard(tag),
      permits(tag),
      policies(tag),
      offerCat(tag),
      idem(tag),
      ops(tag),
      reservations(tag),
      resDetail(tag),
      outbox(tag),
      seqRes(tag),
      allocTarget(tag),
      quotaTarget(tag)
    };
  }
}
