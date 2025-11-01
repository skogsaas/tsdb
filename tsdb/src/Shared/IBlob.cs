namespace Shared;

public interface IBlob
{
    string Name { get; }
    string Path { get; }

    Task<Stream> OpenReadAsync(CancellationToken cancellationToken = default);
    Task<Stream> OpenWriteAsync(CancellationToken cancellationToken = default);
    Task<Stream> OpenAppendAsync(CancellationToken cancellationToken = default);

    Task DeleteAsync(CancellationToken cancellationToken = default);
}
