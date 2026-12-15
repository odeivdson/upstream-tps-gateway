using Gateway.Domain.Models;

namespace Gateway.Application.Ports;

/// <summary>
/// Port de leitura do snapshot ativo e metadados de diagnostico de validacao.
/// </summary>
public interface ISnapshotProvider
{
    GatewaySnapshot? GetCurrentSnapshot();
    long ActiveConfigVersion { get; }
    long? LastRejectedVersion { get; }
    string? LastValidationError { get; }
    bool IsInitialized { get; }
}
