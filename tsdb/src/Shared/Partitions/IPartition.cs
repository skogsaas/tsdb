
namespace Shared.Partitions;

public interface IPartition<T>
{
    string Id { get; }

    TimeWindow Window { get; }

    IList<IShard<T>> Shards { get; }

    Task WriteMetadataAsync(CancellationToken cancellationToken);
    Task DeleteAsync(CancellationToken cancellationToken);
}
