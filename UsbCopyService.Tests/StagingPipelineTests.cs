using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using UsbCopyService.Jobs;

namespace UsbCopyService.Tests;

public sealed class StagingPipelineTests
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(30);

    private static RemoteTreeWalker CreateWalker(FakeFileManager fileManager)
    {
        return new RemoteTreeWalker(fileManager, [], [with(StringComparer.OrdinalIgnoreCase)],
            new StagingProgress((_, _) => Task.CompletedTask));
    }

    private static Task NoWalkCompletedAction(WalkResult walkResult, CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    private static void UpdateMaximum(ref int maximum, int value)
    {
        int current = Volatile.Read(ref maximum);
        while (value > current)
        {
            int previous = Interlocked.CompareExchange(ref maximum, value, current);
            if (previous == current)
            {
                return;
            }

            current = previous;
        }
    }

    [Fact]
    public async Task RunAsync_ZeroParallelDownloads_StillDownloadsWithOneWorker()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("a.txt");
        fileManager.AddFile("b.txt");
        var downloaded = new ConcurrentQueue<string>();
        var pipeline = new StagingPipeline(CreateWalker(fileManager), (entry, _) =>
        {
            downloaded.Enqueue(entry.WirePath);
            return Task.FromResult(true);
        }, NoWalkCompletedAction, 0, 0, TimeSpan.Zero);

        // Act
        (WalkResult result, _) = await pipeline.RunAsync(CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(2, result.Files.Count);
        Assert.Equal(2, downloaded.Count);
    }

    [Fact]
    public async Task RunAsync_PassesCompleteWalkResultToWalkCompletedAction()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("a.txt");
        fileManager.AddFile("sub/b.txt");
        WalkResult? completedWalk = null;
        var pipeline = new StagingPipeline(CreateWalker(fileManager), (_, _) => Task.FromResult(true), (walkResult, _) =>
        {
            completedWalk = walkResult;
            return Task.CompletedTask;
        }, 2, 0, TimeSpan.Zero);

        // Act
        (WalkResult result, _) = await pipeline.RunAsync(CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Same(result, completedWalk);
        Assert.Equal(2, result.Files.Count);
    }

    [Fact]
    public async Task RunAsync_StartsDownloadingBeforeScanCompletes()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("first.txt");
        fileManager.AddFile("later/second.txt");
        TaskCompletionSource laterGate = fileManager.BlockFolder("later");
        var firstDownloaded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var downloaded = new ConcurrentQueue<string>();
        var pipeline = new StagingPipeline(CreateWalker(fileManager), (entry, _) =>
        {
            downloaded.Enqueue(entry.WirePath);
            firstDownloaded.TrySetResult();
            return Task.FromResult(true);
        }, NoWalkCompletedAction, 2, 0, TimeSpan.Zero);

        // Act
        Task<(WalkResult WalkResult, List<RemoteFileEntry> FailedFiles)> runTask = pipeline.RunAsync(CancellationToken.None);
        await firstDownloaded.Task.WaitAsync(TestTimeout);

        // Assert: folder "later" is not read yet, but downloading has already started
        Assert.False(runTask.IsCompleted);
        Assert.Equal("first.txt", Assert.Single(downloaded));

        laterGate.SetResult();
        (WalkResult result, _) = await runTask.WaitAsync(TestTimeout);
        Assert.Equal(2, result.Files.Count);
        Assert.Contains("later/second.txt", downloaded);
    }

    [Fact]
    public async Task RunAsync_DownloadsInParallelUpToTheLimit()
    {
        // Arrange
        const int maxParallelDownloads = 3;
        var fileManager = new FakeFileManager();
        for (int i = 0; i < 10; i++)
        {
            fileManager.AddFile(string.Create(CultureInfo.InvariantCulture, $"file{i}.txt"));
        }

        int inFlight = 0;
        int maxInFlight = 0;
        var limitReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pipeline = new StagingPipeline(CreateWalker(fileManager), async (_, token) =>
        {
            int current = Interlocked.Increment(ref inFlight);
            UpdateMaximum(ref maxInFlight, current);
            if (current == maxParallelDownloads)
            {
                limitReached.TrySetResult();
            }

            //The first wave waits until all downloaders run at the same time
            await limitReached.Task.WaitAsync(TestTimeout, token);
            Interlocked.Decrement(ref inFlight);
            return true;
        }, NoWalkCompletedAction, maxParallelDownloads, 0, TimeSpan.Zero);

        // Act
        (WalkResult result, _) = await pipeline.RunAsync(CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(10, result.Files.Count);
        Assert.Equal(maxParallelDownloads, maxInFlight);
    }

    [Fact]
    public async Task RunAsync_FailedDownload_DoesNotStopOthersAndIsRetriedAfterMainPass()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("a.txt");
        fileManager.AddFile("flaky.txt");
        fileManager.AddFile("sub/b.txt");
        var attempts = new ConcurrentQueue<string>();
        var pipeline = new StagingPipeline(CreateWalker(fileManager), (entry, _) =>
        {
            attempts.Enqueue(entry.WirePath);
            //flaky.txt fails twice and succeeds on the third attempt
            return Task.FromResult(entry.WirePath != "flaky.txt" || attempts.Count(path => path == "flaky.txt") == 3);
        }, NoWalkCompletedAction, 1, 3, TimeSpan.Zero);

        // Act
        (WalkResult result, List<RemoteFileEntry> failedFiles) =
            await pipeline.RunAsync(CancellationToken.None).WaitAsync(TestTimeout);

        // Assert: retries happen only after every file had its first attempt
        Assert.Equal(3, result.Files.Count);
        Assert.Empty(failedFiles);
        string[] expectedAttempts = ["a.txt", "flaky.txt", "sub/b.txt", "flaky.txt", "flaky.txt"];
        Assert.Equal(expectedAttempts, attempts);
    }

    [Fact]
    public async Task RunAsync_DownloadFailingOnEveryAttempt_IsReturnedAsFailed()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("a.txt");
        fileManager.AddFile("broken.txt");
        var attempts = new ConcurrentQueue<string>();
        var pipeline = new StagingPipeline(CreateWalker(fileManager), (entry, _) =>
        {
            attempts.Enqueue(entry.WirePath);
            return Task.FromResult(entry.WirePath != "broken.txt");
        }, NoWalkCompletedAction, 2, 2, TimeSpan.Zero);

        // Act
        (WalkResult result, List<RemoteFileEntry> failedFiles) =
            await pipeline.RunAsync(CancellationToken.None).WaitAsync(TestTimeout);

        // Assert: one first attempt and two extra ones
        Assert.Equal(2, result.Files.Count);
        Assert.Equal("broken.txt", Assert.Single(failedFiles).WirePath);
        Assert.Equal(3, attempts.Count(path => path == "broken.txt"));
    }

    [Fact]
    public async Task RunAsync_ZeroRetryCount_ReturnsFailedDownloadWithoutRetrying()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("broken.txt");
        int attempts = 0;
        var pipeline = new StagingPipeline(CreateWalker(fileManager), (_, _) =>
        {
            Interlocked.Increment(ref attempts);
            return Task.FromResult(false);
        }, NoWalkCompletedAction, 1, 0, TimeSpan.Zero);

        // Act
        (_, List<RemoteFileEntry> failedFiles) = await pipeline.RunAsync(CancellationToken.None).WaitAsync(TestTimeout);

        // Assert
        Assert.Single(failedFiles);
        Assert.Equal(1, attempts);
    }

    [Fact]
    public async Task RunAsync_DownloadException_StopsScanningAndRethrowsOriginalError()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("broken.txt");
        fileManager.AddFile("later/next.txt");
        fileManager.AddFile("later/deeper/last.txt");
        TaskCompletionSource laterGate = fileManager.BlockFolder("later");
        var pipelineToken =
            new TaskCompletionSource<CancellationToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pipeline = new StagingPipeline(CreateWalker(fileManager), (_, token) =>
        {
            pipelineToken.TrySetResult(token);
            throw new UsbCopyJobException("Cannot download file broken.txt");
        }, NoWalkCompletedAction, 1, 0, TimeSpan.Zero);

        // Act: the walker is held on reading "later"; release it only after the pipeline has stopped
        Task<(WalkResult WalkResult, List<RemoteFileEntry> FailedFiles)> runTask = pipeline.RunAsync(CancellationToken.None);
        CancellationToken token = await pipelineToken.Task.WaitAsync(TestTimeout);
        await WaitForCancellation(token);
        laterGate.SetResult();
        var exception = await Assert.ThrowsAsync<UsbCopyJobException>(() => runTask.WaitAsync(TestTimeout));

        // Assert
        Assert.Equal("Cannot download file broken.txt", exception.Message);
        Assert.DoesNotContain("list:later/deeper", fileManager.Events);
    }

    [Fact]
    public async Task RunAsync_ScanFailure_RethrowsScanError()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("a.txt");
        fileManager.AddFile("bad/b.txt");
        fileManager.FailFolder("bad", new IOException("421 Too many connections"));
        var pipeline = new StagingPipeline(CreateWalker(fileManager), (_, _) => Task.FromResult(true),
            NoWalkCompletedAction, 2, 0, TimeSpan.Zero);

        // Act
        var exception = await Assert.ThrowsAsync<UsbCopyJobException>(() =>
            pipeline.RunAsync(CancellationToken.None).WaitAsync(TestTimeout));

        // Assert
        Assert.Contains("bad", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RunAsync_WalkCompletedFailure_IsRethrown()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("a.txt");
        var pipeline = new StagingPipeline(CreateWalker(fileManager), (_, _) => Task.FromResult(true),
            (_, _) => throw new UsbCopyJobException("Not enough free space"), 1, 0, TimeSpan.Zero);

        // Act
        var exception = await Assert.ThrowsAsync<UsbCopyJobException>(() =>
            pipeline.RunAsync(CancellationToken.None).WaitAsync(TestTimeout));

        // Assert
        Assert.Equal("Not enough free space", exception.Message);
    }

    [Fact]
    public async Task RunAsync_JobCancellation_ThrowsOperationCanceled()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("a.txt");
        // ReSharper disable once using
        using var jobCts = new CancellationTokenSource();
        var pipeline = new StagingPipeline(CreateWalker(fileManager), async (_, token) =>
        {
            await jobCts.CancelAsync();
            token.ThrowIfCancellationRequested();
            return true;
        }, NoWalkCompletedAction, 1, 0, TimeSpan.Zero);

        // Act & Assert: cancelling the job (TTL) must surface as OperationCanceledException
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            pipeline.RunAsync(jobCts.Token).WaitAsync(TestTimeout));
    }

    private static async Task WaitForCancellation(CancellationToken token)
    {
        try
        {
            await Task.Delay(TestTimeout, token);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        Assert.Fail("Pipeline was not stopped");
    }
}
