using Shared.Partitions;

namespace Shared.Parquet;

public class ParquetPartitionFactory<T> : IPartitionFactory<T> where T : class, new()
{
    private readonly int _rowGroupSize;

    public ParquetPartitionFactory(int rowGroupSize = 150_000)
    {
        _rowGroupSize = rowGroupSize;
    }

    public Task<IPartition<T>> CreateAsync(IContainer container, PartitionMetadata metadata, CancellationToken cancellationToken = default)
    {
        foreach(var shard in metadata.Shards)
        {
            shard.Path = Path.Combine(metadata.Id, $"{shard.Id}.parquet");
        }

        var partition = new ParquetPartition<T>(metadata, container, _rowGroupSize);

        return Task.FromResult<IPartition<T>>(partition);
    }
}
