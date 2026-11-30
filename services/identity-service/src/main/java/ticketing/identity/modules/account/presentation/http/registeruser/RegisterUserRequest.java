package ticketing.identity.modules.account.presentation.http.registeruser;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record RegisterUserRequest(
    @NotBlank @Email String email,
    @NotBlank @Size(min = 1, max = 120) String displayName,
    @NotBlank @Size(min = 8, max = 128) String password) {}
