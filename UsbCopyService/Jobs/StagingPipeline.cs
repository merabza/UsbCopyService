using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace UsbCopyService.Jobs;

//Staging ფაზის ნაკადი: წყაროს დათვალიერება და ფაილების ჩამოტვირთვა ერთდროულად მიმდინარეობს.
//დამთვალიერებელი ყოველ შერჩეულ ფაილს მაშინვე რიგში აყენებს, ჩამომტვირთავები (maxParallelDownloads ცალი) კი რიგიდან იღებენ.
//ცალკეული ფაილის ჩამოტვირთვის ჩავარდნა (downloadEntry აბრუნებს false-ს) ნაკადს არ აჩერებს: ასეთი ფაილები გროვდება
//და ძირითადი გავლის შემდეგ კიდევ downloadRetryCount-ჯერ იცდება; ვერჩამოტვირთულები შედეგში ბრუნდება.
//ნებისმიერი მონაწილის შეცდომა (გამონაკლისი) დანარჩენებს აჩერებს და გამომძახებელს თავდაპირველი შეცდომა უბრუნდება.
//ეგზემპლარი ერთჯერადია
public sealed class StagingPipeline
{
    private readonly Func<RemoteFileEntry, CancellationToken, Task<bool>> _downloadEntry;
    private readonly int _downloadRetryCount;
    private readonly TimeSpan _downloadRetryDelay;

    //რომელიმე მონაწილე ჩავარდა — დანარჩენები უნდა გაჩერდნენ
    private readonly TaskCompletionSource _failed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    //ფაილები, რომელთა ჩამოტვირთვაც ძირითად გავლაზე ვერ მოხერხდა
    private readonly ConcurrentQueue<RemoteFileEntry> _failedEntries = new();

    private readonly int _maxParallelDownloads;
    private readonly Func<WalkResult, CancellationToken, Task> _onWalkCompleted;
    private readonly RemoteTreeWalker _walker;

    //პირველი ნამდვილი შეცდომა (არა მისით გამოწვეული გაუქმება)
    private Exception? _firstFailure;

    // ReSharper disable once ConvertToPrimaryConstructor
    public StagingPipeline(RemoteTreeWalker walker, Func<RemoteFileEntry, CancellationToken, Task<bool>> downloadEntry,
        Func<WalkResult, CancellationToken, Task> onWalkCompleted, int maxParallelDownloads, int downloadRetryCount,
        TimeSpan downloadRetryDelay)
    {
        _walker = walker;
        _downloadEntry = downloadEntry;
        _onWalkCompleted = onWalkCompleted;
        _maxParallelDownloads = Math.Max(1, maxParallelDownloads);
        _downloadRetryCount = downloadRetryCount;
        _downloadRetryDelay = downloadRetryDelay;
    }

    //აბრუნებს დათვალიერების შედეგს და იმ ფაილებს, რომელთა ჩამოტვირთვაც ყველა მცდელობის შემდეგაც ვერ მოხერხდა
    public async Task<(WalkResult WalkResult, List<RemoteFileEntry> FailedFiles)> RunAsync(
        CancellationToken cancellationToken)
    {
        // ReSharper disable once using
        using var pipelineCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        CancellationToken pipelineToken = pipelineCts.Token;

        var channel = Channel.CreateUnbounded<RemoteFileEntry>(new UnboundedChannelOptions
        {
            SingleWriter = true, SingleReader = _maxParallelDownloads == 1
        });

        //FileManager-ის მეთოდები სინქრონულია (ქსელზე ბლოკავს), ამიტომ თითო მონაწილე საკუთარ ნაკადზე ეშვება
        Task<WalkResult> walkTask = Task.Run(() => Walk(channel.Writer, pipelineToken), CancellationToken.None);
        List<Task> tasks = [walkTask];
        for (int i = 0; i < _maxParallelDownloads; i++)
        {
            tasks.Add(Task.Run(() => DownloadLoop(channel.Reader, pipelineToken), CancellationToken.None));
        }

        Task allTask = Task.WhenAll(tasks);

        //პირველივე ჩავარდნაზე დანარჩენი მონაწილეები ჩერდება
        if (await Task.WhenAny(allTask, _failed.Task) != allTask)
        {
            await pipelineCts.CancelAsync();
        }

        try
        {
            await allTask;
        }
        catch (Exception e)
        {
            //სამუშაოს გაუქმება (TTL-ის ამოწურვა) OperationCanceledException-ად უცვლელად მიდის ზემოთ
            cancellationToken.ThrowIfCancellationRequested();

            //შიდა გაჩერებით გამოწვეული გაუქმებები შედეგია და არა მიზეზი — ზემოთ პირველი ნამდვილი შეცდომა მიდის.
            //შიდა გაუქმება ზემოთ არ უნდა გავიდეს: სამუშაო მას მიტოვებად ჩათვლიდა და staging-ს წაშლიდა
            Exception? firstFailure = Volatile.Read(ref _firstFailure);
            if (firstFailure is not null)
            {
                ExceptionDispatchInfo.Throw(firstFailure);
            }

            throw new UsbCopyJobException("Staging was interrupted unexpectedly", e);
        }

        return (await walkTask, await RetryFailedEntries(cancellationToken));
    }

    //ჩავარდნილი ფაილების დამატებითი მცდელობები ძირითადი გავლის შემდეგ, რიგ-რიგობით; ყოველ გავლას პაუზა უძღვის,
    //რომ დროებით მიზეზს (დაკავებული ფაილი, ქსელის წყვეტა) გავლის დრო ჰქონდეს
    private async Task<List<RemoteFileEntry>> RetryFailedEntries(CancellationToken cancellationToken)
    {
        List<RemoteFileEntry> failedEntries = [.. _failedEntries];
        for (int attempt = 0; attempt < _downloadRetryCount && failedEntries.Count > 0; attempt++)
        {
            await Task.Delay(_downloadRetryDelay, cancellationToken);

            List<RemoteFileEntry> stillFailedEntries = [];
            foreach (RemoteFileEntry entry in failedEntries)
            {
                if (!await Task.Run(() => _downloadEntry(entry, cancellationToken), cancellationToken))
                {
                    stillFailedEntries.Add(entry);
                }
            }

            failedEntries = stillFailedEntries;
        }

        return failedEntries;
    }

    private async Task<WalkResult> Walk(ChannelWriter<RemoteFileEntry> writer, CancellationToken cancellationToken)
    {
        try
        {
            WalkResult walkResult = await _walker.CollectAsync(writer.WriteAsync, cancellationToken);
            writer.Complete();
            await _onWalkCompleted(walkResult, cancellationToken);
            return walkResult;
        }
        catch (Exception e)
        {
            writer.TryComplete();
            Fail(e);
            throw;
        }
    }

    private async Task DownloadLoop(ChannelReader<RemoteFileEntry> reader, CancellationToken cancellationToken)
    {
        try
        {
            await foreach (RemoteFileEntry entry in reader.ReadAllAsync(cancellationToken))
            {
                if (!await _downloadEntry(entry, cancellationToken))
                {
                    _failedEntries.Enqueue(entry);
                }
            }
        }
        catch (Exception e)
        {
            Fail(e);
            throw;
        }
    }

    private void Fail(Exception exception)
    {
        if (exception is not OperationCanceledException)
        {
            Interlocked.CompareExchange(ref _firstFailure, exception, null);
        }

        _failed.TrySetResult();
    }
}
