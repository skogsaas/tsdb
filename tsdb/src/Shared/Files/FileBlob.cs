
using Polly.Retry;
using Polly;

namespace Shared.Files;

internal class FileBlob : IBlob
{
    private static Lazy<ResiliencePipeline> _retry = new(BuildRetry);

    public string Name { get; }

    public string Path { get; }

    public FileBlob(string path)
    {
        Name = System.IO.Path.GetFileName(path);
        Path = path;
    }

    public Task DeleteAsync(CancellationToken cancellationToken = default)
    {
        if (File.Exists(Path))
        {
            File.Delete(Path);
        }

        return Task.CompletedTask;
    }

    public Task<Stream> OpenReadAsync(CancellationToken cancellationToken = default)
    {
        if (!File.Exists(Path))
        {
            return Task.FromResult<Stream>(Stream.Null);
        }

        return _retry.Value.ExecuteAsync((t) => ValueTask.FromResult(File.OpenRead(Path) as Stream), cancellationToken).AsTask();
    }

    public Task<Stream> OpenWriteAsync(CancellationToken cancellationToken = default)
    {
        Directory.CreateDirectory(System.IO.Path.GetDirectoryName(Path)!);

        return _retry.Value.ExecuteAsync((t) => ValueTask.FromResult(File.Open(Path, FileMode.Create, FileAccess.Write) as Stream), cancellationToken).AsTask();
    }

    public Task<Stream> OpenAppendAsync(CancellationToken cancellationToken = default)
    {
        Directory.CreateDirectory(System.IO.Path.GetDirectoryName(Path)!);

        return _retry.Value.ExecuteAsync((t) => ValueTask.FromResult(File.Open(Path, FileMode.Append, FileAccess.Write) as Stream), cancellationToken).AsTask();
    }

    private static ResiliencePipeline BuildRetry()
    {
        return new ResiliencePipelineBuilder()
            .AddRetry(new RetryStrategyOptions {  }) // Add retry using the default options
            .Build(); // Builds the resilience pipeline
    }
}