using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Shared.Files;

public class FileFolder : IFolder
{
    private readonly string _basePath;

    public FileFolder(string basePath)
    {
        _basePath = basePath;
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

    public Task DeleteAsync(CancellationToken cancellationToken)
    {
        if(Directory.Exists(_basePath))
        {
            Directory.Delete(_basePath, true);
        }

        return Task.CompletedTask;
    }

    public Task<IList<IBlob>> ListBlobsAsync(CancellationToken cancellationToken = default)
    {
        // Find all files
        var result = Directory
            .EnumerateFiles(_basePath, "*", SearchOption.AllDirectories)
            .Select(file => new FileBlob(file) as IBlob)
            .ToList();

        return Task.FromResult<IList<IBlob>>(result);
    }
}
