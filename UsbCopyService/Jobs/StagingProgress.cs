using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;

namespace UsbCopyService.Jobs;

//Staging-ის პროგრესის მთვლელები და მათი პერიოდული შეჯამება კლიენტისთვის.
//დათვალიერება და ჩამოტვირთვა ერთდროულად მიმდინარეობს, ამიტომ ცალკეული საქაღალდისა და ფაილის შეტყობინებების ნაცვლად
//ReportInterval-ში ერთხელ ერთი შემაჯამებელი სტრიქონი იგზავნება — და მხოლოდ მაშინ, როცა რამე შეიცვალა.
//მთვლელებს ერთდროულად რამდენიმე ნაკადი ცვლის
public sealed class StagingProgress
{
    private static readonly TimeSpan ReportInterval = TimeSpan.FromSeconds(2);

    private readonly Func<string, CancellationToken, Task> _send;
    private readonly long _startTimestamp = Stopwatch.GetTimestamp();

    private long _bytesAlreadyStaged;
    private long _bytesDownloaded;
    private long _bytesFound;
    private long _bytesInFlight;
    private int _filesAlreadyStaged;
    private int _filesDownloaded;
    private int _filesFound;
    private int _filesInFlight;
    private int _foldersScanned;

    //ბოლოს გაგზავნილი ანგარიში; მხოლოდ რეპორტიორის ციკლიდან იცვლება
    private string? _lastReport;

    //დათვალიერების ხანგრძლივობა ტიკებში; -1 ნიშნავს, რომ დათვალიერება ჯერ არ დასრულებულა
    private long _scanElapsedTicks = -1;

    // ReSharper disable once ConvertToPrimaryConstructor
    public StagingProgress(Func<string, CancellationToken, Task> send)
    {
        _send = send;
    }

    //დათვალიერების ხანგრძლივობა; null — დათვალიერება ჯერ არ დასრულებულა
    public TimeSpan? ScanElapsed
    {
        get
        {
            long ticks = Interlocked.Read(ref _scanElapsedTicks);
            return ticks < 0 ? null : TimeSpan.FromTicks(ticks);
        }
    }

    public void FolderScanned()
    {
        Interlocked.Increment(ref _foldersScanned);
    }

    public void FileFound(long fileLength)
    {
        Interlocked.Increment(ref _filesFound);
        Interlocked.Add(ref _bytesFound, fileLength);
    }

    public void ScanCompleted()
    {
        Interlocked.Exchange(ref _scanElapsedTicks, Stopwatch.GetElapsedTime(_startTimestamp).Ticks);
    }

    //ფაილი წინა ცდიდან უკვე ჩამოტვირთულია
    public void FileAlreadyStaged(long fileLength)
    {
        Interlocked.Increment(ref _filesAlreadyStaged);
        Interlocked.Add(ref _bytesAlreadyStaged, fileLength);
    }

    //აბრუნებს ამჟამად მიმდინარე ჩამოტვირთვების ჯამურ ზომას ამ ფაილის ჩათვლით
    public long DownloadStarted(long fileLength)
    {
        Interlocked.Increment(ref _filesInFlight);
        return Interlocked.Add(ref _bytesInFlight, fileLength);
    }

    public void DownloadFinished(long fileLength, bool succeeded)
    {
        Interlocked.Decrement(ref _filesInFlight);
        Interlocked.Add(ref _bytesInFlight, -fileLength);
        if (!succeeded)
        {
            return;
        }

        Interlocked.Increment(ref _filesDownloaded);
        Interlocked.Add(ref _bytesDownloaded, fileLength);
    }

    //პერიოდული ანგარიში staging-ის განმავლობაში; ჩერდება cancellationToken-ის გაუქმებისას
    public async Task RunReporterAsync(CancellationToken cancellationToken)
    {
        // ReSharper disable once using
        using var timer = new PeriodicTimer(ReportInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken))
            {
                await ReportIfChanged(cancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
            //staging დასრულდა ან სამუშაო გაუქმდა — ანგარიში აღარ გვჭირდება
        }
    }

    //ანგარიშის გაგზავნა მხოლოდ მაშინ, როცა წინა გაგზავნის შემდეგ რამე შეიცვალა
    public async Task ReportIfChanged(CancellationToken cancellationToken)
    {
        string report = BuildReport();
        if (string.Equals(report, _lastReport, StringComparison.Ordinal))
        {
            return;
        }

        _lastReport = report;
        await _send(report, cancellationToken);
    }

    public string BuildReport()
    {
        int filesFound = Volatile.Read(ref _filesFound);
        int filesReady = Volatile.Read(ref _filesDownloaded) + Volatile.Read(ref _filesAlreadyStaged);
        long bytesReady = Interlocked.Read(ref _bytesDownloaded) + Interlocked.Read(ref _bytesAlreadyStaged);
        string scanState = ScanElapsed is null ? "Scanning" : "Scan done";

        return
            $"{scanState}: {Volatile.Read(ref _foldersScanned)} folders, {filesFound} files ({ProgressFormat.Bytes(Interlocked.Read(ref _bytesFound))}); " +
            $"downloaded {filesReady}/{filesFound} files ({ProgressFormat.Bytes(bytesReady)}), " +
            $"downloading {Volatile.Read(ref _filesInFlight)} ({ProgressFormat.Bytes(Interlocked.Read(ref _bytesInFlight))})";
    }

    //staging-ის საბოლოო შეჯამება: რამდენი ჩამოვიტვირთა ამ ცდაში, რა დროში და რა სიჩქარით
    public string BuildSummary()
    {
        TimeSpan elapsed = Stopwatch.GetElapsedTime(_startTimestamp);
        long bytesDownloaded = Interlocked.Read(ref _bytesDownloaded);
        int filesAlreadyStaged = Volatile.Read(ref _filesAlreadyStaged);

        string summary =
            $"Downloaded {Volatile.Read(ref _filesDownloaded)} files ({ProgressFormat.Bytes(bytesDownloaded)}) " +
            $"in {ProgressFormat.Duration(elapsed)} ({ProgressFormat.Speed(bytesDownloaded, elapsed)})";

        return filesAlreadyStaged == 0
            ? summary
            : summary + $"; {filesAlreadyStaged} files were already downloaded";
    }
}
