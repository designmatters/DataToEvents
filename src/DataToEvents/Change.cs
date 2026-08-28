namespace DataToEvents;

/// <summary>
/// One detected transition in a feed's data, scoped to a partition. <see cref="Added{T}"/> is a
/// key seen for the first time (or seen again after a removal), <see cref="Changed{T}"/> a known
/// key whose compared projection differs from the snapshot, <see cref="Removed{T}"/> a known key
/// absent from the current pull. A removal carries no item: the snapshot stores hashes, not
/// payloads, so only the identity survives.
/// </summary>
public abstract record Change<T>(string Partition, string Key);

public sealed record Added<T>(string Partition, string Key, T Item) : Change<T>(Partition, Key);

public sealed record Changed<T>(string Partition, string Key, T Item) : Change<T>(Partition, Key);

public sealed record Removed<T>(string Partition, string Key) : Change<T>(Partition, Key);
