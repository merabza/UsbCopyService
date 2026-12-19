using System.Collections.Generic;

namespace UsbCopyService.Jobs;

//წყაროს ხის დათვალიერების შედეგი
public sealed class WalkResult
{
    // ReSharper disable once ConvertToPrimaryConstructor
    public WalkResult(List<RemoteFileEntry> files, int skippedExisting, List<FailedFile> conflictingFiles)
    {
        Files = files;
        SkippedExisting = skippedExisting;
        ConflictingFiles = conflictingFiles;
    }

    public List<RemoteFileEntry> Files { get; }

    //კლიენტთან უკვე არსებობის გამო გამოტოვებული ფაილების რაოდენობა
    public int SkippedExisting { get; }

    //ფაილები, რომელთა გზაც უკვე შერჩეული ფაილისგან მხოლოდ რეგისტრით განსხვავდება და ამიტომ არ კოპირდება
    public List<FailedFile> ConflictingFiles { get; }
}
