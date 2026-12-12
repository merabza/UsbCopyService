using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using UsbCopyService.Jobs;

namespace UsbCopyService.Tests;

public sealed class StagingProgressTests
{
    [Fact]
    public async Task ReportIfChanged_SendsOnlyWhenSomethingChanged()
    {
        // Arrange
        List<string> sent = [];
        var progress = new StagingProgress((message, _) =>
        {
            sent.Add(message);
            return Task.CompletedTask;
        });
        progress.FolderScanned();
        progress.FileFound(100);

        // Act
        await progress.ReportIfChanged(CancellationToken.None);
        await progress.ReportIfChanged(CancellationToken.None);
        progress.FileAlreadyStaged(100);
        await progress.ReportIfChanged(CancellationToken.None);

        // Assert
        string[] expected =
        [
            "Scanning: 1 folders, 1 files (100 B); downloaded 0/1 files (0 B), downloading 0 (0 B)",
            "Scanning: 1 folders, 1 files (100 B); downloaded 1/1 files (100 B), downloading 0 (0 B)"
        ];
        Assert.Equal(expected, sent);
    }

    [Fact]
    public void DownloadCounters_TrackBytesInFlightAndCompletedDownloads()
    {
        // Arrange
        var progress = new StagingProgress((_, _) => Task.CompletedTask);
        progress.FileFound(100);
        progress.FileFound(300);

        // Act
        long firstInFlight = progress.DownloadStarted(100);
        long bothInFlight = progress.DownloadStarted(300);
        progress.DownloadFinished(100, true);
        progress.DownloadFinished(300, false);
        progress.ScanCompleted();

        // Assert
        Assert.Equal(100, firstInFlight);
        Assert.Equal(400, bothInFlight);
        Assert.NotNull(progress.ScanElapsed);
        Assert.Equal("Scan done: 0 folders, 2 files (400 B); downloaded 1/2 files (100 B), downloading 0 (0 B)",
            progress.BuildReport());
    }

    [Fact]
    public void BuildSummary_MentionsAlreadyDownloadedFilesOnlyWhenPresent()
    {
        // Arrange
        var progress = new StagingProgress((_, _) => Task.CompletedTask);
        progress.DownloadStarted(2048);
        progress.DownloadFinished(2048, true);

        // Act
        string withoutAlreadyDownloaded = progress.BuildSummary();
        progress.FileAlreadyStaged(10);
        string withAlreadyDownloaded = progress.BuildSummary();

        // Assert
        Assert.StartsWith("Downloaded 1 files (2.0 KB) in ", withoutAlreadyDownloaded, StringComparison.Ordinal);
        Assert.DoesNotContain("already", withoutAlreadyDownloaded, StringComparison.Ordinal);
        Assert.EndsWith("; 1 files were already downloaded", withAlreadyDownloaded, StringComparison.Ordinal);
    }

    [Fact]
    public void ScanElapsed_IsNullUntilScanCompletes()
    {
        // Arrange
        var progress = new StagingProgress((_, _) => Task.CompletedTask);

        // Act & Assert
        Assert.Null(progress.ScanElapsed);
        Assert.StartsWith("Scanning:", progress.BuildReport(), StringComparison.Ordinal);
        progress.ScanCompleted();
        Assert.NotNull(progress.ScanElapsed);
        Assert.StartsWith("Scan done:", progress.BuildReport(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task RunReporterAsync_SendsReportOnTickAndStopsOnCancellation()
    {
        // Arrange
        var firstReport = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var progress = new StagingProgress((message, _) =>
        {
            firstReport.TrySetResult(message);
            return Task.CompletedTask;
        });
        progress.FolderScanned();
        // ReSharper disable once using
        using var cts = new CancellationTokenSource();

        // Act
        Task reporter = progress.RunReporterAsync(cts.Token);
        string report = await firstReport.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await cts.CancelAsync();
        await reporter.WaitAsync(TimeSpan.FromSeconds(10));

        // Assert
        Assert.StartsWith("Scanning: 1 folders", report, StringComparison.Ordinal);
        Assert.True(reporter.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task RunReporterAsync_CanceledBeforeFirstTick_ReturnsWithoutSending()
    {
        // Arrange
        int sent = 0;
        var progress = new StagingProgress((_, _) =>
        {
            Interlocked.Increment(ref sent);
            return Task.CompletedTask;
        });
        // ReSharper disable once using
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        // Act
        await progress.RunReporterAsync(cts.Token).WaitAsync(TimeSpan.FromSeconds(10));

        // Assert
        Assert.Equal(0, sent);
    }
}
