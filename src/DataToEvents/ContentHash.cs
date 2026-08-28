using System.Security.Cryptography;
using System.Text.Json;

namespace DataToEvents;

/// <summary>
/// Content hash of a compared projection: SHA-256 over its System.Text.Json form. Serialization
/// of a given .NET type emits properties in a stable order, so equal projections hash equal —
/// but the hash is not stable across renames or reshapes of the projection type, so changing a
/// feed's Compare shape makes every item look changed exactly once. That is the honest outcome:
/// the definition of "changed" changed.
/// </summary>
internal static class ContentHash
{
    private static readonly JsonSerializerOptions Options = new();

    public static string Of(object? projection) =>
        Convert.ToHexString(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(projection, Options)));
}
