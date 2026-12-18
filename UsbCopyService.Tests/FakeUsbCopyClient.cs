using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using UsbCopyService.Jobs;
using UsbCopyServiceShared.Contracts;

namespace UsbCopyService.Tests;

//Test client: receives service messages, reads package bytes straight from PackageSource,
//verifies size and SHA256, restores the files into the destination folder and acknowledges, like UsbCopyConsole
public sealed class FakeUsbCopyClient
{
    private readonly HashSet<string> _ackedPackages = [with(StringComparer.Ordinal)];
    private readonly string _destinationDir;

    private readonly Channel<(string ConnectionId, string Method, string Payload)> _messages =
        Channel.CreateUnbounded<(string ConnectionId, string Method, string Payload)>();

    // ReSharper disable once ConvertToPrimaryConstructor
    public FakeUsbCopyClient(string destinationDir)
    {
        _destinationDir = destinationDir;
    }

    //Connection whose messages the client handles; messages of other connections are ignored
    public string ConnectionId { get; set; } = "connection1";

    public ConcurrentQueue<string> ProgressMessages { get; } = new();

    //Called before every new package is handled (to test reconnects or packages prepared ahead)
    public Func<PackageManifest, Task>? BeforePackage { get; set; }

    //Reject packages instead of acknowledging them
    public bool RejectPackages { get; set; }

    //Error message sent with a rejection
    public string? RejectMessage { get; set; } = "rejected by test";

    //Ignore offered packages: neither restore nor acknowledge them
    public bool IgnorePackages { get; set; }

    //Drop the package being handled (set from BeforePackage): it is neither restored nor acknowledged
    public bool DropCurrentPackage { get; set; }

    //Manifests of the packages that were restored and acknowledged, in order
    public List<PackageManifest> AckedManifests { get; } = [];

    public void OnServerMessage(string connectionId, string method, string payload)
    {
        _messages.Writer.TryWrite((connectionId, method, payload));
    }

    //Handles messages until the job ends; returns the final message (JobCompleted or JobFailed)
    public async Task<(string Method, string Payload)> RunUntilJobEndsAsync(JobManager jobManager,
        CancellationToken cancellationToken)
    {
        await foreach ((string connectionId, string method, string payload) in _messages.Reader.ReadAllAsync(
                           cancellationToken))
        {
            if (!string.Equals(connectionId, ConnectionId, StringComparison.Ordinal))
            {
                continue;
            }

            switch (method)
            {
                case UsbCopyHubEvents.ReceiveProgress:
                    ProgressMessages.Enqueue(payload);
                    break;
                case UsbCopyHubEvents.ReceivePackageReady:
                    await HandlePackage(jobManager, payload);
                    break;
                default:
                    return (method, payload);
            }
        }

        throw new InvalidOperationException("Message stream ended before the job finished");
    }

    private async Task HandlePackage(JobManager jobManager, string manifestJson)
    {
        if (IgnorePackages)
        {
            return;
        }

        PackageManifest manifest = JsonSerializer.Deserialize<PackageManifest>(manifestJson) ??
                                   throw new InvalidOperationException("Invalid package manifest");

        //After a reattach the service offers the current package again; an acknowledged one is skipped
        if (_ackedPackages.Contains(manifest.PackageId))
        {
            return;
        }

        if (BeforePackage is not null)
        {
            await BeforePackage(manifest);
        }

        if (DropCurrentPackage)
        {
            DropCurrentPackage = false;
            return;
        }

        if (RejectPackages)
        {
            _ackedPackages.Add(manifest.PackageId);
            jobManager.AckPackage(ConnectionId, manifest.JobId, manifest.PackageId, false, RejectMessage);
            return;
        }

        PackageSource source = jobManager.ResolvePackage(manifest.JobId, manifest.PackageId) ??
                               throw new InvalidOperationException($"Package {manifest.PackageId} is not offered");
        byte[] content = ReadRange(source);
        if (content.Length != manifest.TransferSize || !string.Equals(Convert.ToHexString(SHA256.HashData(content)),
                manifest.Sha256, StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"Package {manifest.PackageIndex} does not match its manifest");
        }

        Restore(manifest, content);
        _ackedPackages.Add(manifest.PackageId);
        AckedManifests.Add(manifest);
        jobManager.AckPackage(ConnectionId, manifest.JobId, manifest.PackageId, true, null);
    }

    private static byte[] ReadRange(PackageSource source)
    {
        // ReSharper disable once using
        using var fileStream = new FileStream(source.FilePath, FileMode.Open, FileAccess.Read, FileShare.Read);
        fileStream.Seek(source.Offset, SeekOrigin.Begin);
        byte[] content = new byte[source.Length];
        fileStream.ReadExactly(content);
        return content;
    }

    private void Restore(PackageManifest manifest, byte[] content)
    {
        switch (manifest.PackageType)
        {
            case EPackageType.Archive:
                ExtractArchive(content);
                break;
            case EPackageType.WholeFile:
                File.WriteAllBytes(GetTargetPath(manifest), content);
                break;
            case EPackageType.FilePart:
                WritePart(manifest, content);
                break;
            default:
                throw new InvalidOperationException($"Unknown package type {manifest.PackageType}");
        }
    }

    private void ExtractArchive(byte[] content)
    {
        // ReSharper disable once using
        using var zipStream = new MemoryStream(content);
        ZipFile.ExtractToDirectory(zipStream, _destinationDir, true);
    }

    private void WritePart(PackageManifest manifest, byte[] content)
    {
        // ReSharper disable once using
        using var fileStream = new FileStream(GetTargetPath(manifest), FileMode.OpenOrCreate, FileAccess.Write,
            FileShare.None);
        fileStream.SetLength(manifest.FileSize!.Value);
        fileStream.Seek(manifest.PartOffset!.Value, SeekOrigin.Begin);
        fileStream.Write(content);
    }

    private string GetTargetPath(PackageManifest manifest)
    {
        string targetPath = Path.Combine(_destinationDir,
            manifest.RelativePath!.Replace('/', Path.DirectorySeparatorChar));
        Directory.CreateDirectory(Path.GetDirectoryName(targetPath)!);
        return targetPath;
    }
}
