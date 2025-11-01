using ProtoBuf;
using Shared.Partitions;
using System.Runtime.CompilerServices;

namespace Shared.Protobuf;

public class ProtobufShard<T> : IShard<T> where T : class
{
    private readonly ShardMetadata _metadata;

    public int Id => _metadata.Id;

    public int Count => _metadata.Count;

    public IBlob Blob { get; }

    public ProtobufShard(ShardMetadata metadata, IBlob blob)
    {
        _metadata = metadata;
        Blob = blob;
    }

    public Task DeleteAsync(CancellationToken cancellationToken = default)
    {
        return Blob.DeleteAsync(cancellationToken);
    }

    public async IAsyncEnumerable<T> ReadAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await using var stream = await Blob.OpenReadAsync(cancellationToken);

        while (stream.Position < stream.Length)
        {
            var entity = Serializer.DeserializeWithLengthPrefix<T>(stream, PrefixStyle.Fixed32);
            
            if(entity != null)
            {
                yield return entity;
            }
        }
    }

    public async Task WriteAsync(IAsyncEnumerable<T> entities, CancellationToken cancellationToken = default)
    {
        await using var stream = await Blob.OpenWriteAsync(cancellationToken);
        await using var buffer = new BufferedStream(stream, bufferSize: 1024 * 1024);

        await foreach (var entity in entities.WithCancellation(cancellationToken))
        {
            Serializer.SerializeWithLengthPrefix(buffer, entity, PrefixStyle.Fixed32);
            _metadata.Count++;
        }
    }

    public async Task AppendAsync(IAsyncEnumerable<T> entities, CancellationToken cancellationToken = default)
    {
        await using var stream = await Blob.OpenAppendAsync(cancellationToken);
        await using var buffer = new BufferedStream(stream, bufferSize: 1024 * 1024);

        await foreach (var entity in entities.WithCancellation(cancellationToken))
        {
            Serializer.SerializeWithLengthPrefix(buffer, entity, PrefixStyle.Fixed32);
            _metadata.Count++;
        }
    }
}