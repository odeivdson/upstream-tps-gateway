using Gateway.Domain.Models;
using Gateway.Domain.Validation;

namespace Gateway.Application.Ports;

public sealed record ConfigMutationResult(
    bool Succeeded,
    int StatusCode,
    string? ErrorCode,
    string? ErrorMessage,
    GatewaySnapshot? Snapshot = null);

public sealed record ConfigHistoryEntry(
    long ConfigVersion,
    long? PreviousConfigVersion,
    int GlobalMaxTps,
    int SafetyMarginTps,
    string? UpdatedBy,
    string? UpdatedAt,
    string? ArchivedAt,
    int LaneCount);

/// <summary>
/// Port de mutacao segura (CAS, historico e rollback) da configuracao dinamica no MongoDB.
/// </summary>
public interface IConfigMutationStore
{
    Task<ConfigMutationResult> UpdateConfigAsync(
        RawGatewayConfig rawConfig,
        long expectedPreviousVersion,
        string updatedBy,
        CancellationToken cancellationToken);

    Task<IReadOnlyList<ConfigHistoryEntry>> GetHistoryAsync(
        int limit,
        CancellationToken cancellationToken);

    Task<ConfigMutationResult> RollbackToVersionAsync(
        long targetVersion,
        string updatedBy,
        CancellationToken cancellationToken);
}
