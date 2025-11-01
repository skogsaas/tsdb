using Microsoft.Extensions.DependencyInjection;

namespace Shared.Files;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddKeyedFileContainer(
        this IServiceCollection services,
        object key,
        string basePath)
    {
        services.AddKeyedSingleton<IContainer, FileContainer>(key, (sp, _) => new FileContainer(basePath));

        return services;
    }
}
