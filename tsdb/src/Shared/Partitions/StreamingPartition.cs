
namespace Shared.Partitions;

internal class StreamingPartition<T>
{
    private readonly IPartition<T> _partition;
    private readonly List<StreamingShard<T>> _shards;

    public IPartition<T> Partition => _partition;
    public string Id => _partition.Id;
    public TimeWindow Window => _partition.Window;
    public IList<StreamingShard<T>> Shards => _shards;

    public StreamingPartition(IPartition<T> partition, int capacity)
    {
        _partition = partition;
        _shards = partition.Shards
            .Select(shard => new StreamingShard<T>(shard, capacity))
            .ToList();
    }

    public Task CompleteAsync(CancellationToken cancellationToken = default)
    {
        return Task.WhenAll(_shards.Select(shard => shard.CompleteAsync(cancellationToken)));
    }
}
