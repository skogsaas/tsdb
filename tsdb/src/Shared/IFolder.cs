namespace Shared;

public interface IFolder
{
    IBlob RefBlob(string path);
    IFolder RefFolder(string path);

    Task<IList<IBlob>> ListBlobsAsync(CancellationToken cancellationToken = default);
    Task DeleteAsync(CancellationToken cancellationToken);
}
