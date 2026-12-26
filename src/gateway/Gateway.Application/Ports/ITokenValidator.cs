namespace Gateway.Application.Ports;

public readonly record struct TokenValidationOutcome(
    bool IsValid,
    string? ClientId,
    string? FailureReason);

/// <summary>
/// Port de validacao JWT de entrada contra cache JWKS em memoria.
/// </summary>
public interface ITokenValidator
{
    bool IsInitialized { get; }
    TokenValidationOutcome ValidateBearerHeader(ReadOnlySpan<char> authorizationHeader);
    ValueTask<TokenValidationOutcome> ValidateBearerHeaderAsync(string? authorizationHeader, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(ValidateBearerHeader(authorizationHeader is null ? ReadOnlySpan<char>.Empty : authorizationHeader.AsSpan()));
}
