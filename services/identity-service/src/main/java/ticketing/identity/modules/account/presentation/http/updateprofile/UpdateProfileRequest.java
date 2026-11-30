package ticketing.identity.modules.account.presentation.http.updateprofile;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record UpdateProfileRequest(@NotBlank @Size(min = 1, max = 120) String displayName) {}
