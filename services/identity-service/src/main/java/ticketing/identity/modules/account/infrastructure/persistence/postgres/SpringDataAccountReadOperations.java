package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.data.repository.query.Param;

public interface SpringDataAccountReadOperations extends Repository<UserJpaEntity, UUID> {
  @Query(
      value =
          "SELECT CAST(u.id AS VARCHAR(36)), u.normalized_email, u.display_name, u.status,"
              + " u.eligibility_version"
              + " FROM users u WHERE u.id = :userId",
      nativeQuery = true)
  List<Object[]> findUserRowById(@Param("userId") UUID userId);

  @Query(
      value =
          "SELECT CAST(u.id AS VARCHAR(36)), u.normalized_email, u.display_name, u.status,"
              + " u.eligibility_version"
              + " FROM users u ORDER BY u.created_at ASC",
      nativeQuery = true)
  List<Object[]> findAllUserRows();

  @Query(
      value =
          "SELECT CAST(ur.user_id AS VARCHAR(36)), r.code"
              + " FROM user_roles ur JOIN roles r ON r.id = ur.role_id"
              + " WHERE ur.user_id = :userId",
      nativeQuery = true)
  List<Object[]> findRoleCodesByUserId(@Param("userId") UUID userId);

  @Query(
      value =
          "SELECT CAST(ur.user_id AS VARCHAR(36)), r.code"
              + " FROM user_roles ur JOIN roles r ON r.id = ur.role_id",
      nativeQuery = true)
  List<Object[]> findAllUserRoleCodes();

  @Query(
      value =
          "SELECT CAST(m.group_id AS VARCHAR(36))"
              + " FROM customer_group_memberships m"
              + " JOIN customer_groups g ON g.id = m.group_id"
              + " WHERE m.customer_id = :userId AND g.status = 'ACTIVE'",
      nativeQuery = true)
  List<String> findActiveGroupIdsByUserId(@Param("userId") UUID userId);
}
