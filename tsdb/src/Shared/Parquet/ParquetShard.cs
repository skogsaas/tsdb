using Parquet.Serialization;
using Shared.Partitions;
using System.Runtime.CompilerServices;

namespace Shared.Parquet;

public class ParquetShard<T> : IShard<T> where T : class, new()
{
    private readonly int _rowGroupSize;
    private readonly ShardMetadata _metadata;

    public int Id => _metadata.Id;
    public int Count => _metadata.Count;
    public IBlob Blob { get; }

    public ParquetShard(ref ShardMetadata metadata, IBlob blob, int rowGroupSize = 150_000)
    {
        _metadata = metadata;
        Blob = blob;
        _rowGroupSize = rowGroupSize;
    }

    public Task DeleteAsync(CancellationToken cancellationToken = default)
    {
        return Blob.DeleteAsync(cancellationToken);
    }

    public async IAsyncEnumerable<T> ReadAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        using var stream = await Blob.OpenReadAsync(cancellationToken);

        var options = new ParquetSerializerOptions
        {
            RowGroupSize = _rowGroupSize
        };

        await foreach (var entity in stream.ReadParquetAsync<T>(options, cancellationToken))
        {
            yield return entity;
        }
    }

    public async Task WriteAsync(IAsyncEnumerable<T> entities, CancellationToken cancellationToken = default)
    {
        using var stream = await Blob.OpenWriteAsync(cancellationToken);

        var options = new ParquetSerializerOptions
        {
            RowGroupSize = _rowGroupSize
        };

        var count = await stream.WriteParquetAsync<T>(entities, options, cancellationToken);

        _metadata.Count = count;
    }

    public async Task AppendAsync(IAsyncEnumerable<T> entities, CancellationToken cancellationToken = default)
    {
        using var stream = await Blob.OpenAppendAsync(cancellationToken);

        var options = new ParquetSerializerOptions
        {
            RowGroupSize = _rowGroupSize
        };

        var count = await stream.WriteParquetAsync<T>(entities, options, cancellationToken);

        _metadata.Count += count;
    }
}