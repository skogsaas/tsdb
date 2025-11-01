namespace Shared.Partitions;

public interface IPartitionFactory<T>
{
    Task<IPartition<T>> CreateAsync(IContainer container, PartitionMetadata metadata, CancellationToken cancellationToken = default);
}
