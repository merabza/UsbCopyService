namespace UsbCopyService.Jobs;

//ფაილი, რომლის კოპირებაც ვერ მოხერხდა, და მიზეზი — კლიენტს სამუშაოს ბოლოს ეცნობება
public sealed record FailedFile(string WirePath, string Reason);
