using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ParametersManagement.LibFileParameters.Models;
using UsbCopyService.Hubs;
using UsbCopyService.Jobs;
using UsbCopyService.Settings;
using UsbCopyServiceShared.Contracts;

namespace UsbCopyService.Tests;

//Whole job with a disk source: concurrent scan and download, planning, package delivery to a test client,
//reconnects, failures and resuming after a service restart
public sealed class CopyJobEndToEndTests : IDisposable
{
    private const int KiloByte = JobTestEnvironment.KiloByte;
    private const int MegaByte = JobTestEnvironment.MegaByte;

    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(60);

    private readonly JobTestEnvironment _environment = new();
    private readonly RecordingLogger<JobManager> _logger = new();

    public void Dispose()
    {
        _environment.Dispose();
    }

    private JobManager CreateJobManager(UsbCopySettings settings, FakeUsbCopyClient client)
    {
        return new JobManager(_logger, TestHubContext.Create(client.OnServerMessage), settings);
    }

    private async Task<(string Method, string Payload)> ResumeAndRun(string jobId, FakeUsbCopyClient client,
        UsbCopySettings? settings = null)
    {
        JobManager jobManager = CreateJobManager(settings ?? _environment.CreateSettings(), client);
        Assert.Equal(EResumeJobStatus.Attached, jobManager.ResumeJob(client.ConnectionId, jobId).Status);
        return await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);
    }

    [Fact]
    public async Task Job_CopiesSelectedFilesThroughAllPackageTypes()
    {
        // Arrange
        Dictionary<string, byte[]> expected = new(StringComparer.Ordinal);
        _environment.AddSourceFile(expected, "root.txt", 10 * KiloByte);
        _environment.AddSourceFile(expected, "docs/a.txt", 300 * KiloByte);
        _environment.AddSourceFile(expected, "docs/b.txt", 300 * KiloByte);
        _environment.AddSourceFile(expected, "docs/c.txt", 300 * KiloByte);
        _environment.AddSourceFile(expected, "docs/d.txt", 300 * KiloByte);
        _environment.AddSourceFile(expected, "logs/log_20260102120000.txt", KiloByte);
        _environment.AddSourceFile(expected, "media/video.bin", 1536 * KiloByte);
        _environment.AddSourceFile(expected, "backups/db.bak", 5 * MegaByte);
        //Not copied: older dated version, folder with a special character, file already at the client
        _environment.AddSourceFile(null, "logs/log_20260101120000.txt", KiloByte);
        _environment.AddSourceFile(null, "skip#me/x.txt", KiloByte);
        _environment.AddSourceFile(null, "already.txt", KiloByte);

        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        JobManager jobManager = CreateJobManager(_environment.CreateSettings(), client);

        //Packages: 0-1 archives, 2 whole file, 3-5 parts of the big file
        bool secondArchivePreparedAhead = false;
        bool firstArchiveCleanedAndSaved = false;
        bool wholeFileCleaned = false;
        bool bigFileKeptBetweenParts = false;
        client.BeforePackage = async manifest =>
        {
            string jobDir = _environment.GetJobDir(manifest.JobId);
            string srcDir = Path.Combine(jobDir, "src");
            switch (manifest.PackageIndex)
            {
                case 0:
                    secondArchivePreparedAhead = await JobTestEnvironment.WaitUntil(() =>
                        File.Exists(Path.Combine(jobDir, "out", "package_0001.zip")));
                    break;
                case 1:
                    JobState? state = JobStateStore.TryLoad(jobDir);
                    firstArchiveCleanedAndSaved = !File.Exists(Path.Combine(jobDir, "out", "package_0000.zip")) &&
                                                  !File.Exists(Path.Combine(srcDir, "docs", "a.txt")) &&
                                                  state is { Phase: EJobPhase.Transferring, NextPackageIndex: 1 } &&
                                                  state.BytesTransferred == client.AckedManifests[0].TransferSize;
                    break;
                case 3:
                    wholeFileCleaned = !File.Exists(Path.Combine(srcDir, "media", "video.bin"));
                    break;
                case 4:
                    bigFileKeptBetweenParts = File.Exists(Path.Combine(srcDir, "backups", "db.bak"));
                    break;
            }
        };

        // Act
        (string? jobId, string? error) = jobManager.StartJob(client.ConnectionId, "Test", ["already.txt"]);
        (string method, string payload) =
            await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Null(error);
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        var summary = JsonSerializer.Deserialize<JobSummary>(payload);
        Assert.NotNull(summary);
        Assert.Equal(expected.Count, summary.FilesTotal);
        Assert.Equal(1, summary.FilesSkipped);
        Assert.Equal(7867L * KiloByte, summary.BytesOriginal);
        Assert.Equal(client.AckedManifests.Sum(manifest => manifest.TransferSize), summary.BytesTransferred);
        Assert.Equal(6, summary.PackagesTotal);
        Assert.True(secondArchivePreparedAhead);
        Assert.True(firstArchiveCleanedAndSaved);
        Assert.True(wholeFileCleaned);
        Assert.True(bigFileKeptBetweenParts);
        Assert.All(client.AckedManifests, manifest => Assert.Matches("^[0-9a-f]{32}$", manifest.PackageId));
        Assert.Contains($"Job {jobId} for project Test started", client.ProgressMessages);
        Assert.Contains(client.ProgressMessages,
            message => message.StartsWith("Selected 8 files", StringComparison.Ordinal));
        Assert.Contains(client.ProgressMessages,
            message => message.StartsWith("Downloaded 8 files", StringComparison.Ordinal));
        Assert.Contains("Prepared 6 packages", client.ProgressMessages);
        Assert.Contains("Package 6/6 delivered", client.ProgressMessages);
        Assert.True(_logger.Contains(LogLevel.Information, "staging finished: Downloaded 8 files"));
        Assert.True(_logger.Contains(LogLevel.Information, "package 6/6"));
        Assert.True(_logger.Contains(LogLevel.Information, $"Job {jobId} completed in"));
        Assert.True(_logger.Contains(LogLevel.Debug, "downloading backups"));
        Assert.False(_logger.Contains(LogLevel.Debug, "discarded a package prepared ahead"));
        _environment.AssertDestinationMatches(expected);
        Assert.False(Directory.Exists(_environment.GetJobDir(jobId!)));
    }

    [Fact]
    public async Task Job_ExcludeSet_SkipsExcludedFolders()
    {
        // Arrange
        Dictionary<string, byte[]> expected = new(StringComparer.Ordinal);
        _environment.AddSourceFile(expected, "proj/src/code.cs", KiloByte);
        _environment.AddSourceFile(null, "proj/obj/out.dll", KiloByte);
        UsbCopySettings settings = _environment.CreateSettings();
        settings.ExcludeSets["Build"] = new ExcludeSet { FolderFileMasks = [@"*\obj"] };
        settings.Projects["Test"].ExcludeSetName = "Build";
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        JobManager jobManager = CreateJobManager(settings, client);

        // Act
        jobManager.StartJob(client.ConnectionId, "Test", []);
        (string method, _) =
            await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        _environment.AssertDestinationMatches(expected);
    }

    [Fact]
    public async Task Job_StaleDownloadTempNextToSource_IsRemovedBeforeDownload()
    {
        // Arrange: an interrupted earlier download left a temp file next to the source file
        Dictionary<string, byte[]> expected = new(StringComparer.Ordinal);
        _environment.AddSourceFile(expected, "a.txt", KiloByte);
        string staleTemp = Path.Combine(_environment.SourceDir, "a.txt.dwn");
        JobTestEnvironment.WriteFile(staleTemp, 10);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        JobManager jobManager = CreateJobManager(_environment.CreateSettings(), client);

        // Act
        jobManager.StartJob(client.ConnectionId, "Test", []);
        (string method, _) =
            await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        Assert.False(File.Exists(staleTemp));
        _environment.AssertDestinationMatches(expected);
    }

    [Fact]
    public async Task Job_LockedStaleDownloadTemp_LogsWarningAndReportsFileAsFailed()
    {
        // Arrange
        _environment.AddSourceFile(null, "a.txt", KiloByte);
        string staleTemp = Path.Combine(_environment.SourceDir, "a.txt.dwn");
        JobTestEnvironment.WriteFile(staleTemp, 10);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        JobManager jobManager = CreateJobManager(_environment.CreateSettings(), client);

        // Act
        (string Method, string Payload) result;
        using (new FileStream(staleTemp, FileMode.Open, FileAccess.Read, FileShare.None))
        {
            jobManager.StartJob(client.ConnectionId, "Test", []);
            result = await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);
        }

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, result.Method);
        Assert.Contains(client.ProgressMessages,
            message => message.StartsWith("WARNING: 1 file(s) could not be copied:", StringComparison.Ordinal) &&
                       message.Contains("a.txt: cannot download from the source (3 attempts)",
                           StringComparison.Ordinal));
        Assert.True(_logger.Contains(LogLevel.Warning, "Cannot delete stale download temp for a.txt"));
        Assert.Empty(client.AckedManifests);
    }

    [Fact]
    public async Task Job_ClientReconnectWhileJobWaits_ReceivesOfferAgainOnNewConnection()
    {
        // Arrange
        Dictionary<string, byte[]> expected = new(StringComparer.Ordinal);
        _environment.AddSourceFile(expected, "a.txt", 10 * KiloByte);
        _environment.AddSourceFile(expected, "b.bin", 1536 * KiloByte);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        JobManager jobManager = CreateJobManager(_environment.CreateSettings(), client);

        //The first offer is lost with the connection; the job notices the detach, waits, and offers the package
        //again on the new connection
        EResumeJobStatus? resumeStatus = null;
        client.BeforePackage = async manifest =>
        {
            if (resumeStatus is null)
            {
                jobManager.DetachForConnection(client.ConnectionId);
                await Task.Delay(300);
                client.ConnectionId = "connection2";
                resumeStatus = jobManager.ResumeJob(client.ConnectionId, manifest.JobId).Status;
                client.DropCurrentPackage = true;
            }
        };

        // Act
        jobManager.StartJob(client.ConnectionId, "Test", []);
        (string method, _) =
            await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(EResumeJobStatus.Attached, resumeStatus);
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        Assert.True(_logger.Contains(LogLevel.Information, "reattached to connection connection2"));
        _environment.AssertDestinationMatches(expected);
    }

    [Fact]
    public async Task Job_FileFailingOnEveryAttempt_IsSkippedAndReportedWhileOthersAreDelivered()
    {
        // Arrange
        Dictionary<string, byte[]> expected = new(StringComparer.Ordinal);
        _environment.AddSourceFile(expected, "a.txt", 10 * KiloByte);
        _environment.AddSourceFile(expected, "b.txt", 10 * KiloByte);
        _environment.AddSourceFile(null, "z/locked.bin", 10 * KiloByte);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        JobManager jobManager = CreateJobManager(_environment.CreateSettings(), client);

        // Act: the locked file cannot be downloaded on any attempt
        string? jobId;
        (string Method, string Payload) result;
        using (new FileStream(Path.Combine(_environment.SourceDir, "z", "locked.bin"), FileMode.Open, FileAccess.Read,
                   FileShare.None))
        {
            (jobId, _) = jobManager.StartJob(client.ConnectionId, "Test", []);
            result = await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);
        }

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, result.Method);
        var summary = JsonSerializer.Deserialize<JobSummary>(result.Payload);
        Assert.NotNull(summary);
        Assert.Equal(2, summary.FilesTotal);
        Assert.Equal(20L * KiloByte, summary.BytesOriginal);
        //The warning is sent when staging ends and once more right before the job completes
        Assert.Equal(2,
            client.ProgressMessages.Count(message =>
                message.StartsWith("WARNING: 1 file(s) could not be copied:", StringComparison.Ordinal) &&
                message.Contains("z/locked.bin: cannot download from the source (3 attempts)",
                    StringComparison.Ordinal)));
        Assert.True(_logger.Contains(LogLevel.Warning, "cannot download file z/locked.bin"));
        _environment.AssertDestinationMatches(expected);
        Assert.False(Directory.Exists(_environment.GetJobDir(jobId!)));
    }

    [Fact]
    public async Task Job_FileFailingOnce_IsDownloadedByRetry()
    {
        // Arrange
        Dictionary<string, byte[]> expected = new(StringComparer.Ordinal);
        _environment.AddSourceFile(expected, "a.txt", 10 * KiloByte);
        _environment.AddSourceFile(expected, "z/locked.bin", 10 * KiloByte);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        UsbCopySettings settings = _environment.CreateSettings();
        settings.DownloadRetryCount = 1;
        settings.DownloadRetryDelaySeconds = 1;
        JobManager jobManager = CreateJobManager(settings, client);

        // Act: the file is released after its first attempt has failed, before the retry
        // ReSharper disable once using
        var lockStream = new FileStream(Path.Combine(_environment.SourceDir, "z", "locked.bin"), FileMode.Open,
            FileAccess.Read, FileShare.None);
        try
        {
            jobManager.StartJob(client.ConnectionId, "Test", []);
            Task<(string Method, string Payload)> runTask =
                client.RunUntilJobEndsAsync(jobManager, CancellationToken.None);
            Assert.True(await JobTestEnvironment.WaitUntil(() =>
                _logger.Contains(LogLevel.Warning, "cannot download file z/locked.bin")));
            await lockStream.DisposeAsync();
            (string method, _) = await runTask.WaitAsync(TestTimeout);

            // Assert
            Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
            Assert.DoesNotContain(client.ProgressMessages,
                message => message.StartsWith("WARNING", StringComparison.Ordinal));
            _environment.AssertDestinationMatches(expected);
        }
        finally
        {
            await lockStream.DisposeAsync();
        }
    }

    [Fact]
    public async Task Job_ResumedInStagingPhase_SkipsAlreadyStagedFiles()
    {
        // Arrange: a service restart finds a job interrupted while staging, with one file already downloaded
        Dictionary<string, byte[]> expected = new(StringComparer.Ordinal);
        _environment.AddSourceFile(expected, "a.txt", 10 * KiloByte);
        _environment.AddSourceFile(expected, "b.txt", 10 * KiloByte);
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir = Directory.CreateDirectory(_environment.GetJobDir(jobId)).FullName;
        JobStateStore.Save(jobDir,
            new JobState
            {
                JobId = jobId, ProjectName = "Test", Phase = EJobPhase.Staging, CreatedAtUtc = DateTime.UtcNow
            });
        Directory.CreateDirectory(Path.Combine(jobDir, "src"));
        File.Copy(Path.Combine(_environment.SourceDir, "a.txt"), Path.Combine(jobDir, "src", "a.txt"));
        var client = new FakeUsbCopyClient(_environment.DestinationDir);

        // Act
        (string method, _) = await ResumeAndRun(jobId, client);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        Assert.Contains(client.ProgressMessages,
            message => message.EndsWith("1 files were already downloaded", StringComparison.Ordinal));
        _environment.AssertDestinationMatches(expected);
    }

    [Fact]
    public async Task Job_ResumedInTransferringPhase_StillReportsFilesThatFailedWhileStaging()
    {
        // Arrange: a transferring job restored from disk still reports the files that failed while staging
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir = _environment.SaveTransferringState(jobId, 0, [JobTestEnvironment.ArchivePackage("c.txt", 50)]);
        JobState state = JobStateStore.TryLoad(jobDir)!;
        state.FailedFiles = [new FailedFile("X/Elite.zip", "its path differs only by letter case from X/ELITE.zip")];
        JobStateStore.Save(jobDir, state);
        JobTestEnvironment.WriteFile(Path.Combine(jobDir, "src", "c.txt"), 50);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);

        // Act
        (string method, _) = await ResumeAndRun(jobId, client);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        string warning = Assert.Single(client.ProgressMessages,
            message => message.StartsWith("WARNING", StringComparison.Ordinal));
        Assert.Contains("X/Elite.zip: its path differs only by letter case from X/ELITE.zip", warning,
            StringComparison.Ordinal);
    }

    [Fact]
    public async Task Job_ClientRejectsPackage_FailsAndDeletesWorkDir()
    {
        // Arrange
        _environment.AddSourceFile(null, "a.txt", 10 * KiloByte);
        _environment.AddSourceFile(null, "b.bin", 1536 * KiloByte);
        var client = new FakeUsbCopyClient(_environment.DestinationDir) { RejectPackages = true };
        JobManager jobManager = CreateJobManager(_environment.CreateSettings(), client);

        // Act
        (string? jobId, _) = jobManager.StartJob(client.ConnectionId, "Test", []);
        (string method, string payload) =
            await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobFailed, method);
        Assert.StartsWith("Client rejected package ", payload, StringComparison.Ordinal);
        Assert.EndsWith(": rejected by test", payload, StringComparison.Ordinal);
        Assert.False(Directory.Exists(_environment.GetJobDir(jobId!)));
    }

    [Fact]
    public async Task Job_RejectWithoutMessageWhileNextPackageFails_DiscardsPreparedPackage()
    {
        // Arrange: the next package cannot be prepared because its staged file is locked
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir = _environment.SaveTransferringState(jobId, 0,
            [JobTestEnvironment.WholeFilePackage("a.bin", 10), JobTestEnvironment.WholeFilePackage("b.bin", 10)]);
        JobTestEnvironment.WriteFile(Path.Combine(jobDir, "src", "a.bin"), 10);
        string lockedFile = Path.Combine(jobDir, "src", "b.bin");
        JobTestEnvironment.WriteFile(lockedFile, 10);
        var client = new FakeUsbCopyClient(_environment.DestinationDir) { RejectPackages = true, RejectMessage = null };

        // Act
        (string Method, string Payload) result;
        using (new FileStream(lockedFile, FileMode.Open, FileAccess.Read, FileShare.None))
        {
            result = await ResumeAndRun(jobId, client);
        }

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobFailed, result.Method);
        Assert.EndsWith(": unknown error", result.Payload, StringComparison.Ordinal);
        Assert.True(_logger.Contains(LogLevel.Debug, $"Job {jobId} discarded a package prepared ahead"));
    }

    [Fact]
    public async Task Job_AckTimeout_FailsButKeepsStateForResume()
    {
        // Arrange
        _environment.AddSourceFile(null, "a.txt", 10 * KiloByte);
        UsbCopySettings settings = _environment.CreateSettings();
        settings.AckTimeoutMinutes = 0;
        var client = new FakeUsbCopyClient(_environment.DestinationDir) { IgnorePackages = true };
        JobManager jobManager = CreateJobManager(settings, client);

        // Act
        (string? jobId, _) = jobManager.StartJob(client.ConnectionId, "Test", []);
        (string method, string payload) =
            await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobFailed, method);
        Assert.Equal("Client did not acknowledge package within 0 minutes", payload);
        JobState? state = JobStateStore.TryLoad(_environment.GetJobDir(jobId!));
        Assert.NotNull(state);
        Assert.Equal(EJobPhase.Transferring, state.Phase);
        Assert.Equal(1, state.PackagesTotal);
        Assert.True(_logger.Contains(LogLevel.Error, $"Job {jobId} failed"));
    }

    [Fact]
    public async Task Job_DetachedLongerThanTtl_IsAbandonedAndCleanedUp()
    {
        // Arrange
        _environment.AddSourceFile(null, "a.txt", 10 * KiloByte);
        UsbCopySettings settings = _environment.CreateSettings();
        settings.DetachedJobTtlMinutes = 0;
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        var sentToConnections = new ConcurrentQueue<string?>();
        var jobManager = new JobManager(_logger, TestHubContext.Create((connectionId, method, payload) =>
        {
            sentToConnections.Enqueue(connectionId);
            client.OnServerMessage(connectionId, method, payload);
        }), settings);

        // Act: the connection drops at once and the TTL is zero, so the job counts as abandoned.
        // ResumeJob is polled only after the abandonment: before the TTL timer fires it would reattach the job
        (string? jobId, _) = jobManager.StartJob(client.ConnectionId, "Test", []);
        jobManager.DetachForConnection(client.ConnectionId);
        bool cleanedUp = await JobTestEnvironment.WaitUntil(() =>
            _logger.Contains(LogLevel.Information, $"Job {jobId} abandoned") &&
            !Directory.Exists(_environment.GetJobDir(jobId!)) &&
            jobManager.ResumeJob("connection2", jobId!).Status == EResumeJobStatus.NotFound);

        // Assert: nothing is sent while no client is attached
        Assert.True(cleanedUp);
        Assert.True(_logger.Contains(LogLevel.Information, $"Job {jobId} abandoned"));
        Assert.DoesNotContain(null, sentToConnections);
    }

    [Fact]
    public async Task Job_ResumedInTransferringPhase_ContinuesFromNextPackageAndCleansDeliveredOnes()
    {
        // Arrange: delivered are an archive, a whole file and the first part of the big file;
        //left are the last part of the big file and a second archive
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir = _environment.SaveTransferringState(jobId, 3, [
            JobTestEnvironment.ArchivePackage("a.txt", 40),
            JobTestEnvironment.WholeFilePackage("whole.bin", 100),
            JobTestEnvironment.FilePartPackage("big.bin", 300, 0, 2, 0, 200),
            JobTestEnvironment.FilePartPackage("big.bin", 300, 1, 2, 200, 100),
            JobTestEnvironment.ArchivePackage("c.txt", 50)
        ]);
        string srcDir = Path.Combine(jobDir, "src");
        JobTestEnvironment.WriteFile(Path.Combine(srcDir, "a.txt"), 40);
        JobTestEnvironment.WriteFile(Path.Combine(srcDir, "whole.bin"), 100);
        JobTestEnvironment.WriteFile(Path.Combine(srcDir, "big.bin"), 300);
        byte[] lastArchiveFile = JobTestEnvironment.WriteFile(Path.Combine(srcDir, "c.txt"), 50);
        string deliveredZip = Path.Combine(jobDir, "out", "package_0000.zip");
        JobTestEnvironment.WriteFile(deliveredZip, 10);

        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        List<int> offeredPackages = [];
        bool deliveredFilesCleanedUp = false;
        client.BeforePackage = manifest =>
        {
            offeredPackages.Add(manifest.PackageIndex);
            if (manifest.PackageIndex == 3)
            {
                //Files of delivered packages are gone; the big file stays until its last part is acknowledged
                deliveredFilesCleanedUp = !File.Exists(Path.Combine(srcDir, "a.txt")) && !File.Exists(deliveredZip) &&
                                          !File.Exists(Path.Combine(srcDir, "whole.bin")) &&
                                          File.Exists(Path.Combine(srcDir, "big.bin"));
            }

            return Task.CompletedTask;
        };

        // Act
        (string method, string payload) = await ResumeAndRun(jobId, client);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        int[] expectedOffers = [3, 4];
        Assert.Equal(expectedOffers, offeredPackages);
        Assert.True(deliveredFilesCleanedUp);
        Assert.Equal(5, JsonSerializer.Deserialize<JobSummary>(payload)?.PackagesTotal);
        Assert.True(_logger.Contains(LogLevel.Information, "restored from disk at package 3/5"));
        Assert.Equal(lastArchiveFile, await File.ReadAllBytesAsync(Path.Combine(_environment.DestinationDir, "c.txt")));
        Assert.False(Directory.Exists(jobDir));
    }

    [Fact]
    public async Task Job_ResumedAfterLastPartWasDelivered_DeletesTheBigFile()
    {
        // Arrange
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir = _environment.SaveTransferringState(jobId, 2, [
            JobTestEnvironment.FilePartPackage("big.bin", 300, 0, 2, 0, 200),
            JobTestEnvironment.FilePartPackage("big.bin", 300, 1, 2, 200, 100),
            JobTestEnvironment.ArchivePackage("c.txt", 50)
        ]);
        string bigFile = Path.Combine(jobDir, "src", "big.bin");
        JobTestEnvironment.WriteFile(bigFile, 300);
        JobTestEnvironment.WriteFile(Path.Combine(jobDir, "src", "c.txt"), 50);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        bool bigFileDeleted = false;
        client.BeforePackage = _ =>
        {
            bigFileDeleted = !File.Exists(bigFile);
            return Task.CompletedTask;
        };

        // Act
        (string method, _) = await ResumeAndRun(jobId, client);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        Assert.True(bigFileDeleted);
    }

    [Fact]
    public async Task Job_ServingParts_DeletesBigFileOnlyAfterItsLastPart()
    {
        // Arrange
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir = _environment.SaveTransferringState(jobId, 0, [
            JobTestEnvironment.FilePartPackage("big.bin", 300, 0, 2, 0, 200),
            JobTestEnvironment.FilePartPackage("big.bin", 300, 1, 2, 200, 100),
            JobTestEnvironment.ArchivePackage("c.txt", 50)
        ]);
        string bigFile = Path.Combine(jobDir, "src", "big.bin");
        byte[] bigContent = JobTestEnvironment.WriteFile(bigFile, 300);
        JobTestEnvironment.WriteFile(Path.Combine(jobDir, "src", "c.txt"), 50);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        bool keptAfterFirstPart = false;
        bool deletedAfterLastPart = false;
        client.BeforePackage = manifest =>
        {
            if (manifest.PackageIndex == 1)
            {
                keptAfterFirstPart = File.Exists(bigFile);
            }
            else if (manifest.PackageIndex == 2)
            {
                deletedAfterLastPart = !File.Exists(bigFile);
            }

            return Task.CompletedTask;
        };

        // Act
        (string method, _) = await ResumeAndRun(jobId, client);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        Assert.True(keptAfterFirstPart);
        Assert.True(deletedAfterLastPart);
        Assert.Equal(bigContent, await File.ReadAllBytesAsync(Path.Combine(_environment.DestinationDir, "big.bin")));
    }

    [Fact]
    public async Task Job_FilesThatCannotBeDeleted_AreReportedAndJobStillCompletes()
    {
        // Arrange: files are readable but cannot be deleted while the test holds them open
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir = _environment.SaveTransferringState(jobId, 2, [
            JobTestEnvironment.FilePartPackage("big.bin", 300, 0, 2, 0, 200),
            JobTestEnvironment.FilePartPackage("big.bin", 300, 1, 2, 200, 100),
            JobTestEnvironment.ArchivePackage("c.txt", 50)
        ]);
        string bigFile = Path.Combine(jobDir, "src", "big.bin");
        string archivedFile = Path.Combine(jobDir, "src", "c.txt");
        JobTestEnvironment.WriteFile(bigFile, 300);
        JobTestEnvironment.WriteFile(archivedFile, 50);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);

        // Act
        (string Method, string Payload) result;
        using (new FileStream(bigFile, FileMode.Open, FileAccess.Read, FileShare.Read))
        using (new FileStream(archivedFile, FileMode.Open, FileAccess.Read, FileShare.Read))
        {
            result = await ResumeAndRun(jobId, client);
        }

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, result.Method);
        Assert.Equal(2,
            _logger.Entries.Count(entry =>
                entry.Level == LogLevel.Warning && entry.Message.Contains("Cannot cleanup delivered package files",
                    StringComparison.Ordinal)));
        Assert.True(_logger.Contains(LogLevel.Warning, "Cannot cleanup work directory"));
    }

    [Fact]
    public async Task Job_ResumedWithAllPackagesDelivered_CompletesWithoutPreparingAnything()
    {
        // Arrange
        string jobId = Guid.NewGuid().ToString("N");
        _environment.SaveTransferringState(jobId, 2, [JobTestEnvironment.WholeFilePackage("a.bin", 10)]);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);

        // Act
        (string method, _) = await ResumeAndRun(jobId, client);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        Assert.Empty(client.AckedManifests);
        Assert.False(_logger.Contains(LogLevel.Debug, "discarded a package prepared ahead"));
    }

    [Fact]
    public async Task Job_ResumedWithoutPlan_CompletesWithoutPackages()
    {
        // Arrange
        string jobId = Guid.NewGuid().ToString("N");
        _environment.SaveTransferringState(jobId, 0, null);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);

        // Act
        (string method, _) = await ResumeAndRun(jobId, client);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        Assert.Empty(client.AckedManifests);
    }

    [Fact]
    public async Task Job_ResumedWithLostStagedData_FailsAndDeletesWorkDir()
    {
        // Arrange
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir =
            _environment.SaveTransferringState(jobId, 0, [JobTestEnvironment.WholeFilePackage("lost.bin", 100)]);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);

        // Act
        (string method, string payload) = await ResumeAndRun(jobId, client);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobFailed, method);
        Assert.Equal("Staged data lost for lost.bin, a new job must be started", payload);
        Assert.False(Directory.Exists(jobDir));
    }

    [Fact]
    public async Task Job_ResumedWithUnknownPackageType_Fails()
    {
        // Arrange
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir = _environment.SaveTransferringState(jobId, 0, [
            new PlannedPackageState
            {
                PackageType = (EPackageType)99, Files = [JobTestEnvironment.RootFileState("a.bin", 10)]
            }
        ]);
        JobTestEnvironment.WriteFile(Path.Combine(jobDir, "src", "a.bin"), 10);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);

        // Act
        (string method, string payload) = await ResumeAndRun(jobId, client);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobFailed, method);
        Assert.Equal("Unknown package type 99", payload);
    }

    [Fact]
    public async Task Job_PartBeyondEndOfStagedFile_FailsWithUnexpectedEnd()
    {
        // Arrange: the planned part reaches past the end of the staged file
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir = _environment.SaveTransferringState(jobId, 0,
            [JobTestEnvironment.FilePartPackage("big.bin", 300, 1, 2, 200, 200)]);
        JobTestEnvironment.WriteFile(Path.Combine(jobDir, "src", "big.bin"), 300);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);

        // Act
        (string method, string payload) = await ResumeAndRun(jobId, client);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobFailed, method);
        Assert.StartsWith("Unexpected end of file ", payload, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Job_UnreadableStagedFile_FailsUnexpectedlyAndKeepsState()
    {
        // Arrange
        string jobId = Guid.NewGuid().ToString("N");
        string jobDir =
            _environment.SaveTransferringState(jobId, 0, [JobTestEnvironment.WholeFilePackage("a.bin", 10)]);
        string lockedFile = Path.Combine(jobDir, "src", "a.bin");
        JobTestEnvironment.WriteFile(lockedFile, 10);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);

        // Act
        (string Method, string Payload) result;
        using (new FileStream(lockedFile, FileMode.Open, FileAccess.Read, FileShare.None))
        {
            result = await ResumeAndRun(jobId, client);
        }

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobFailed, result.Method);
        Assert.True(_logger.Contains(LogLevel.Error, $"Job {jobId} failed unexpectedly"));
        Assert.True(File.Exists(Path.Combine(jobDir, JobStateStore.StateFileName)));
    }

    [Fact]
    public async Task Job_ReserveLargerThanFreeSpace_FailsButKeepsStateForResume()
    {
        // Arrange: the archive reserve (twice the archive volume) does not fit, a single volume would
        string? root = Path.GetPathRoot(Path.GetFullPath(_environment.WorkDir));
        long freeBytes = new DriveInfo(root!).AvailableFreeSpace;
        _environment.AddSourceFile(null, "a.txt", 10 * KiloByte);
        UsbCopySettings settings = _environment.CreateSettings();
        settings.ArchiveVolumeMaxSizeMb = (int)(freeBytes / 4 * 3 / MegaByte);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        JobManager jobManager = CreateJobManager(settings, client);

        // Act
        (string? jobId, _) = jobManager.StartJob(client.ConnectionId, "Test", []);
        (string method, string payload) =
            await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobFailed, method);
        Assert.StartsWith("Not enough free space on ", payload, StringComparison.Ordinal);
        Assert.True(File.Exists(Path.Combine(_environment.GetJobDir(jobId!), JobStateStore.StateFileName)));
    }

    [Fact]
    public async Task Job_ProgressSendFailures_DoNotStopTheJob()
    {
        // Arrange
        Dictionary<string, byte[]> expected = new(StringComparer.Ordinal);
        _environment.AddSourceFile(expected, "a.txt", 10 * KiloByte);
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        IHubContext<UsbCopyHub> hubContext = TestHubContext.Create((connectionId, method, payload) =>
        {
            if (method == UsbCopyHubEvents.ReceiveProgress)
            {
                throw new InvalidOperationException("send failed");
            }

            client.OnServerMessage(connectionId, method, payload);
        });
        var jobManager = new JobManager(_logger, hubContext, _environment.CreateSettings());

        // Act
        jobManager.StartJob(client.ConnectionId, "Test", []);
        (string method, _) =
            await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobCompleted, method);
        Assert.True(_logger.Contains(LogLevel.Warning, "Cannot send ReceiveProgress message for job"));
        _environment.AssertDestinationMatches(expected);
    }

    [Fact]
    public async Task Job_InvalidStoragePath_Fails()
    {
        // Arrange: the storage path lies inside a regular file, so the folder cannot be created
        string blocker = Path.Combine(_environment.RootDir, "blocker");
        await File.WriteAllTextAsync(blocker, "x");
        UsbCopySettings settings = _environment.CreateSettings();
        settings.FileStorages["Local"].FileStoragePath = Path.Combine(blocker, "sub");
        var client = new FakeUsbCopyClient(_environment.DestinationDir);
        JobManager jobManager = CreateJobManager(settings, client);

        // Act
        jobManager.StartJob(client.ConnectionId, "Test", []);
        (string method, string payload) =
            await client.RunUntilJobEndsAsync(jobManager, CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(UsbCopyHubEvents.ReceiveJobFailed, method);
        Assert.Equal("fileManager does not created", payload);
    }

    [Fact]
    public async Task Job_RestoredStagingWithoutStorage_Fails()
    {
        // Arrange
        var state = new JobState
        {
            JobId = Guid.NewGuid().ToString("N"),
            ProjectName = "Test",
            Phase = EJobPhase.Staging,
            CreatedAtUtc = DateTime.UtcNow
        };
        var failure = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        IHubContext<UsbCopyHub> hubContext = TestHubContext.Create((_, method, payload) =>
        {
            if (method == UsbCopyHubEvents.ReceiveJobFailed)
            {
                failure.TrySetResult(payload);
            }
        });
        // ReSharper disable once using
        using var job = new CopyJob(NullLogger.Instance, hubContext, _environment.CreateSettings(), "connection1",
            state, null, null);

        // Act
        job.Start(_ => finished.TrySetResult());
        string message = await failure.Task.WaitAsync(TestTimeout);
        await finished.Task.WaitAsync(TestTimeout);

        // Assert
        Assert.Equal("File storage for project Test is not configured", message);
        Assert.True(job.IsFinished);
    }

    [Fact]
    public async Task Detach_OnFinishedJob_KeepsConnection()
    {
        // Arrange: a job over an empty source finishes right away
        UsbCopySettings settings = _environment.CreateSettings();
        var state = new JobState
        {
            JobId = Guid.NewGuid().ToString("N"),
            ProjectName = "Test",
            Phase = EJobPhase.Staging,
            CreatedAtUtc = DateTime.UtcNow
        };
        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // ReSharper disable once using
        using var job = new CopyJob(NullLogger.Instance, TestHubContext.Create((_, _, _) => { }), settings,
            "connection1", state, settings.FileStorages["Local"], null);
        job.Start(_ => finished.TrySetResult());
        await finished.Task.WaitAsync(TestTimeout);

        // Act
        job.Detach();

        // Assert
        Assert.True(job.IsFinished);
        Assert.Equal("connection1", job.CurrentConnectionId);
    }
}
