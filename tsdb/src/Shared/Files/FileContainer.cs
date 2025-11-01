namespace Shared.Files;

public class FileContainer : IContainer
{
    private readonly string _basePath;

    public FileContainer(string basePath)
    {
        _basePath = basePath;

        if (!Directory.Exists(_basePath))
        {
            Directory.CreateDirectory(_basePath);
        }
    }

    public IBlob RefBlob(string path)
    {
        var blobPath = Path.Combine(_basePath, path);
        return new FileBlob(blobPath);
    }

    public IFolder RefFolder(string path)
    {
        var blobPath = Path.Combine(_basePath, path);
        return new FileFolder(blobPath);
    }

    public Task<IList<IBlob>> ListBlobsAsync(string? path = null, CancellationToken cancellationToken = default)
    {
        // Find all files
        var searchPath = string.IsNullOrEmpty(path) ? _basePath : Path.Combine(_basePath, path);

        var result = Directory
            .EnumerateFiles(searchPath, "*", SearchOption.AllDirectories)
            .Select(file => new FileBlob(file) as IBlob)
            .ToList();

        return Task.FromResult<IList<IBlob>>(result);
    }
}
