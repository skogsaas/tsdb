namespace Shared;

public interface IContainer
{
    IBlob RefBlob(string path);
    IFolder RefFolder(string path);

    Task<IList<IBlob>> ListBlobsAsync(string? path = null, CancellationToken cancellationToken = default);
}
