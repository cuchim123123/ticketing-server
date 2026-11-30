package ticketing.identity.modules.account.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.PasswordHash;
import ticketing.identity.modules.account.domain.valueobjects.UserId;

public interface UserRepository {
  boolean existsByEmail(Email email);

  Optional<User> findById(UserId id);

  Optional<User> findByEmail(Email email);

  Optional<PasswordHash> findPasswordHashByUserId(UserId id);

  List<User> findAll();

  void saveNewUser(User user, PasswordHash passwordHash);

  User updateUser(User user);
}
