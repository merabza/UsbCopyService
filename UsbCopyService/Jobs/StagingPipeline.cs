using System;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace UsbCopyService.Jobs;

//Staging ფაზის ნაკადი: წყაროს დათვალიერება და ფაილების ჩამოტვირთვა ერთდროულად მიმდინარეობს.
//დამთვალიერებელი ყოველ შერჩეულ ფაილს მაშინვე რიგში აყენებს, ჩამომტვირთავები (maxParallelDownloads ცალი) კი რიგიდან იღებენ.
//ნებისმიერი მონაწილის შეცდომა დანარჩენებს აჩერებს და გამომძახებელს თავდაპირველი შეცდომა უბრუნდება.
//ეგზემპლარი ერთჯერადია
public sealed class StagingPipeline
{
    private readonly Func<RemoteFileEntry, CancellationToken, Task> _downloadEntry;

    //რომელიმე მონაწილე ჩავარდა — დანარჩენები უნდა გაჩერდნენ
    private readonly TaskCompletionSource _failed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly int _maxParallelDownloads;
    private readonly Func<WalkResult, CancellationToken, Task> _onWalkCompleted;
    private readonly RemoteTreeWalker _walker;

    //პირველი ნამდვილი შეცდომა (არა მისით გამოწვეული გაუქმება)
    private Exception? _firstFailure;

    // ReSharper disable once ConvertToPrimaryConstructor
    public StagingPipeline(RemoteTreeWalker walker, Func<RemoteFileEntry, CancellationToken, Task> downloadEntry,
        Func<WalkResult, CancellationToken, Task> onWalkCompleted, int maxParallelDownloads)
    {
        _walker = walker;
        _downloadEntry = downloadEntry;
        _onWalkCompleted = onWalkCompleted;
        _maxParallelDownloads = Math.Max(1, maxParallelDownloads);
    }

    public async Task<WalkResult> RunAsync(CancellationToken cancellationToken)
    {
        // ReSharper disable once using
        using var pipelineCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        CancellationToken pipelineToken = pipelineCts.Token;

        Channel<RemoteFileEntry> channel = Channel.CreateUnbounded<RemoteFileEntry>(new UnboundedChannelOptions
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

        return await walkTask;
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
                await _downloadEntry(entry, cancellationToken);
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
