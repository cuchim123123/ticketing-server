package ticketing.identity.modules.account.presentation.http.authenticateuser;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;

public record AuthenticateUserRequest(@NotBlank @Email String email, @NotBlank String password) {}
