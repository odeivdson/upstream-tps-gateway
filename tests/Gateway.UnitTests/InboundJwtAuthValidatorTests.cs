using System.IdentityModel.Tokens.Jwt;
using System.Security.Claims;
using System.Security.Cryptography;
using Gateway.Infrastructure.Auth;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.IdentityModel.Tokens;

namespace Gateway.UnitTests;

public sealed class InboundJwtAuthValidatorTests
{
    private static (InboundJwtAuthValidator Validator, RsaSecurityKey SigningKey) CreateValidator()
    {
        var rsa = RSA.Create(2048);
        var key = new RsaSecurityKey(rsa) { KeyId = "test-kid-1" };
        var jwk = JsonWebKeyConverter.ConvertFromRSASecurityKey(key);
        jwk.KeyId = key.KeyId;
        var jwks = new JsonWebKeySet();
        jwks.Keys.Add(jwk);

        var options = new KeycloakAuthOptions(
            Issuer: "http://keycloak:8080/realms/gateway-realm",
            Audience: "upstream-tps-gateway",
            JwksUrl: "http://keycloak:8080/realms/gateway-realm/protocol/openid-connect/certs");

        var validator = new InboundJwtAuthValidator(
            new HttpClient(),
            options,
            NullLogger<InboundJwtAuthValidator>.Instance);
        validator.SetJwksForTesting(jwks);

        return (validator, key);
    }

    private static string CreateJwt(RsaSecurityKey key, string clientId, DateTime? expires = null, string? aud = null)
    {
        var handler = new JwtSecurityTokenHandler();
        var effectiveExp = expires ?? DateTime.UtcNow.AddMinutes(5);
        var token = handler.CreateJwtSecurityToken(
            issuer: "http://keycloak:8080/realms/gateway-realm",
            audience: aud ?? "upstream-tps-gateway",
            subject: new ClaimsIdentity([new Claim("azp", clientId)]),
            notBefore: effectiveExp.AddMinutes(-10),
            expires: effectiveExp,
            signingCredentials: new SigningCredentials(key, SecurityAlgorithms.RsaSha256));

        return handler.WriteToken(token);
    }

    [Fact]
    public void ValidateBearerHeader_Should_Accept_Valid_Jwt_And_Extract_ClientId()
    {
        var (validator, key) = CreateValidator();
        var jwt = CreateJwt(key, "svc-payments-client");

        var outcome = validator.ValidateBearerHeader($"Bearer {jwt}".AsSpan());

        Assert.True(outcome.IsValid);
        Assert.Equal("svc-payments-client", outcome.ClientId);
        Assert.Null(outcome.FailureReason);
    }

    [Fact]
    public void ValidateBearerHeader_Should_Reject_Missing_Or_Expired_Or_WrongAudience_Token()
    {
        var (validator, key) = CreateValidator();

        Assert.False(validator.ValidateBearerHeader(ReadOnlySpan<char>.Empty).IsValid);

        var expired = CreateJwt(key, "svc-payments-client", expires: DateTime.UtcNow.AddMinutes(-5));
        var expiredOutcome = validator.ValidateBearerHeader($"Bearer {expired}".AsSpan());
        Assert.False(expiredOutcome.IsValid);
        Assert.Equal("token_expired", expiredOutcome.FailureReason);

        var wrongAud = CreateJwt(key, "svc-payments-client", aud: "other-service");
        Assert.False(validator.ValidateBearerHeader($"Bearer {wrongAud}".AsSpan()).IsValid);
    }

    [Fact]
    public void ValidateBearerHeader_Should_Reject_Unknown_Kid_Without_Throwing()
    {
        var (validator, _) = CreateValidator();
        var otherRsa = RSA.Create(2048);
        var unknownKey = new RsaSecurityKey(otherRsa) { KeyId = "unknown-kid-999" };
        var jwt = CreateJwt(unknownKey, "svc-payments-client");

        var outcome = validator.ValidateBearerHeader($"Bearer {jwt}".AsSpan());

        Assert.False(outcome.IsValid);
        Assert.Equal("invalid_signature", outcome.FailureReason);
    }
}
