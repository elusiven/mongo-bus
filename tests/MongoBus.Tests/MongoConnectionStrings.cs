using MongoDB.Driver;

namespace MongoBus.Tests;

internal static class MongoConnectionStrings
{
    // MongoUrlBuilder.ToString() redacts credentials (MongoDB.Driver 3.14+); MongoUrl.Url keeps them.
    public static string WithApplicationName(string connectionString, string? applicationName) =>
        new MongoUrlBuilder(connectionString) { ApplicationName = applicationName }.ToMongoUrl().Url;
}
