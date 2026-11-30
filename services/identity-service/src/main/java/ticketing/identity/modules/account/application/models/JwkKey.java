package ticketing.identity.modules.account.application.models;

public record JwkKey(String kty, String use, String alg, String kid, String n, String e) {}
