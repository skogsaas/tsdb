using Shared.Partitions;
using System.Text.Json;

namespace Shared.Parquet;

public class ParquetPartition<T> : IPartition<T> where T : class, new()
{
    private readonly PartitionMetadata _metadata;
    private readonly IContainer _container;
    private readonly List<IShard<T>> _shards;

    public string Id => _metadata.Id;

    public TimeWindow Window => _metadata;

    public IList<IShard<T>> Shards => _shards;

    public ParquetPartition(PartitionMetadata metadata, IContainer container, int rowGroupSize = 150_000)
    {
        _metadata = metadata;
        _container = container;

        _shards = metadata.Shards
            .Select(shard => new ParquetShard<T>(ref shard, container.RefBlob(shard.Path), rowGroupSize) as IShard<T>)
            .ToList();
    }

    public async Task DeleteAsync(CancellationToken cancellationToken)
    {
        var folder = _container.RefFolder(_metadata.Id);
        await folder.DeleteAsync(cancellationToken);
    }

    public async Task WriteMetadataAsync(CancellationToken cancellationToken)
    {
        var metadataBlob = _container.RefBlob(Path.Combine(_metadata.Id, Constants.MetaName));
        using var stream = await metadataBlob.OpenWriteAsync(cancellationToken);
        await JsonSerializer.SerializeAsync(stream, _metadata, cancellationToken: cancellationToken);
    }
}
