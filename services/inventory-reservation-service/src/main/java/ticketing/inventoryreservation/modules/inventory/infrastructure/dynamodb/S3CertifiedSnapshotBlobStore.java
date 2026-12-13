package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;

/**
 * S3 blob adapter for GZIP-compressed, SHA-256-verified certified lane snapshots so recovery
 * snapshots are never truncated or rejected by DynamoDB's 400 KB item size limit.
 */
public final class S3CertifiedSnapshotBlobStore {
  private final S3Client s3Client;
  private final String bucketName;

  public S3CertifiedSnapshotBlobStore(S3Client s3Client, String bucketName) {
    this.s3Client = Objects.requireNonNull(s3Client, "s3Client required");
    if (bucketName == null || bucketName.isBlank()) {
      throw new IllegalArgumentException("bucketName required");
    }
    this.bucketName = bucketName.trim();
  }

  public record StoredSnapshotBlob(
      String bucket, String objectKey, String sha256Hex, long compressedBytes) {}

  public StoredSnapshotBlob putCompressedSnapshot(
      LaneKey laneKey, long epoch, long sequence, byte[] rawJsonBytes) {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(rawJsonBytes, "rawJsonBytes required");
    byte[] compressed = gzip(rawJsonBytes);
    String sha256Hex = sha256Hex(compressed);
    String objectKey = buildObjectKey(laneKey, epoch, sequence);
    s3Client.putObject(
        PutObjectRequest.builder()
            .bucket(bucketName)
            .key(objectKey)
            .contentType("application/json")
            .contentEncoding("gzip")
            .build(),
        RequestBody.fromBytes(compressed));
    return new StoredSnapshotBlob(bucketName, objectKey, sha256Hex, compressed.length);
  }

  public byte[] fetchAndVerify(String bucket, String objectKey, String expectedSha256Hex) {
    if (bucket == null || bucket.isBlank() || objectKey == null || objectKey.isBlank()) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION, "Certified snapshot S3 pointer is incomplete");
    }
    byte[] compressed =
        s3Client
            .getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key(objectKey).build())
            .asByteArray();
    verifySha256(compressed, expectedSha256Hex, objectKey);
    return gunzip(compressed);
  }

  static String buildObjectKey(LaneKey laneKey, long epoch, long sequence) {
    return String.format(
        "snapshots/%s/lane-%d/e%010d-s%012d.json.gz",
        laneKey.performanceId(), laneKey.laneId(), epoch, sequence);
  }

  static byte[] gzip(byte[] raw) {
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
        GZIPOutputStream gzipOut = new GZIPOutputStream(baos)) {
      gzipOut.write(raw);
      gzipOut.finish();
      return baos.toByteArray();
    } catch (IOException ex) {
      throw new IllegalStateException("Failed GZIP-compressing certified snapshot", ex);
    }
  }

  static byte[] gunzip(byte[] compressed) {
    try (GZIPInputStream gzipIn = new GZIPInputStream(new ByteArrayInputStream(compressed))) {
      return gzipIn.readAllBytes();
    } catch (IOException ex) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Failed GZIP-decompressing certified snapshot: " + ex.getMessage());
    }
  }

  static String sha256Hex(byte[] bytes) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(md.digest(bytes));
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
    }
  }

  static void verifySha256(byte[] payload, String expectedHex, String location) {
    if (expectedHex == null || expectedHex.isBlank()) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Missing SHA-256 checksum on certified snapshot " + location);
    }
    String actualHex = sha256Hex(payload);
    if (!MessageDigest.isEqual(
        actualHex.getBytes(StandardCharsets.UTF_8), expectedHex.getBytes(StandardCharsets.UTF_8))) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Certified snapshot SHA-256 mismatch for " + location);
    }
  }
}
