using Insite.Tsdb.Shared.Hosts;
using Microsoft.Extensions.DependencyInjection;
using Shared.Partitions;

namespace Shared.Hosts;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddIngestHost<T>(this IServiceCollection services) where T : class
    {        
        // Add the actual ingestion host.
        services.AddSingleton<IngestHost<T>>();
        
        // Resolve the partition service from the host.
        services.AddSingleton<IWriteService<T>>(sp => sp.GetRequiredService<IngestHost<T>>());

        // Register the ingestion host as a hosted service in order to start it.
        services.AddHostedService<IngestHost<T>>(sp => sp.GetRequiredService<IngestHost<T>>());

        return services;
    }

    public static IServiceCollection AddCompressorHost<T>(this IServiceCollection services) where T : class
    {
        // Register the compressor host as a hosted service in order to start it.
        services.AddHostedService<CompressorHost<T>>();

        return services;
    }
}
