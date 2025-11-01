using Shared.Partitions;

namespace Shared.Protobuf;

public class ProtobufPartitionFactory<T> : IPartitionFactory<T> where T : class
{
    public Task<IPartition<T>> CreateAsync(IContainer container, PartitionMetadata metadata, CancellationToken cancellationToken = default)
    {
        foreach (var shard in metadata.Shards)
        {
            shard.Path = Path.Combine(metadata.Id, $"{shard.Id}.protobuf");
        }

        var partition = new ProtobufPartition<T>(metadata, container);

        return Task.FromResult<IPartition<T>>(partition);
    }
}
