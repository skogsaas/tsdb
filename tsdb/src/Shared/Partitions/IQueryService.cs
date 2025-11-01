namespace Shared.Partitions;

public interface IQueryService<T>
{
    /// <summary>
    /// Reads entities from all partitions locally available.
    /// </summary>
    /// <param name="shardKey">The sharding key value, not to be comfused with the shard-ID.</param>
    /// <param name="startAt">Optional: Inclusive start at timestamp</param>
    /// <param name="endAt">Optional: Inclusive end at timestamp</param>
    /// <param name="cancellationToken">Cancellation token</param>
    /// <returns>Async enumerable of entities</returns>
    IAsyncEnumerable<T> QueryAsync(
        int shardKey,
        DateTimeOffset? startAt,
        DateTimeOffset? endAt,
        CancellationToken cancellationToken = default);
}
