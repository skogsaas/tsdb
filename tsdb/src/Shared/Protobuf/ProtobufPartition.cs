using Shared.Partitions;
using System.Text.Json;

namespace Shared.Protobuf;

public class ProtobufPartition<T> : IPartition<T> where T : class
{
    private readonly PartitionMetadata _metadata;
    private readonly IContainer _container;
    private readonly List<IShard<T>> _shards;

    public string Id => _metadata.Id;

    public TimeWindow Window => _metadata;

    public IList<IShard<T>> Shards => _shards;

    public ProtobufPartition(PartitionMetadata metadata, IContainer container)
    {
        _metadata = metadata;
        _container = container;
        _shards = metadata.Shards
            .Select(shard => new ProtobufShard<T>(shard, container.RefBlob(shard.Path)) as IShard<T>)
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
        await using var stream = await metadataBlob.OpenWriteAsync(cancellationToken);
        await JsonSerializer.SerializeAsync(stream, _metadata, cancellationToken: cancellationToken);
    }
}