using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using Testcontainers.Minio;
using Xunit;

namespace MongoBus.Tests;

public class MinioFixture : IAsyncLifetime
{
    // Deliberately an older release without AWS flexible-checksum support, standing in for
    // S3-compatible stores that reject the checksums AWS SDK v4 sends by default.
    // MinIO's own images on Docker Hub and Quay are no longer publicly pullable, so this uses
    // Bitnami's archived build of the same release. Its entrypoint is a setup script, so minio is
    // started directly, as root because the image's default user cannot write the module's /data.
    private readonly MinioContainer _container = new MinioBuilder("bitnamilegacy/minio:2023.1.31@sha256:e2c08c6211b358cbdb20c2e97fb234fb1e08077b485aef2065bfa80b9d6d42e7")
        .WithEntrypoint("minio")
        .WithCreateParameterModifier(parameters => parameters.User = "root")
        .Build();

    public string ServiceUrl => _container.GetConnectionString();
    public string AccessKey => _container.GetAccessKey();
    public string SecretKey => _container.GetSecretKey();

    public async ValueTask InitializeAsync()
    {
        await _container.StartAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await _container.StopAsync();
    }

    public async Task CreateBucketAsync(string bucketName)
    {
        using var client = CreateClient();
        await client.PutBucketAsync(bucketName);
    }

    public async Task<string> GetObjectMetadataValueAsync(string bucketName, string key, string metadataName)
    {
        using var client = CreateClient();
        var response = await client.GetObjectMetadataAsync(bucketName, key);
        return response.Metadata[metadataName];
    }

    public async Task PutObjectAsync(string bucketName, string key, string content)
    {
        using var client = CreateClient();
        await client.PutObjectAsync(new PutObjectRequest { BucketName = bucketName, Key = key, ContentBody = content });
    }

    private AmazonS3Client CreateClient() =>
        new(AccessKey, SecretKey, new AmazonS3Config
        {
            ServiceURL = ServiceUrl,
            ForcePathStyle = true,
            RequestChecksumCalculation = RequestChecksumCalculation.WHEN_REQUIRED,
            ResponseChecksumValidation = ResponseChecksumValidation.WHEN_REQUIRED
        });
}
