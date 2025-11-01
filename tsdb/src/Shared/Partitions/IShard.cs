namespace Shared.Partitions;

public interface IShard<T>
{
    int Id { get; }
    int Count { get; }

    IBlob Blob { get; }

    IAsyncEnumerable<T> ReadAsync(CancellationToken cancellationToken = default);

    Task WriteAsync(IAsyncEnumerable<T> entities, CancellationToken cancellationToken = default);
    Task AppendAsync(IAsyncEnumerable<T> entities, CancellationToken cancellationToken = default);

    Task DeleteAsync(CancellationToken cancellationToken = default);
}
