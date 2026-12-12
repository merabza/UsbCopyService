using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.SignalR;
using Moq;
using UsbCopyService.Hubs;

namespace UsbCopyService.Tests;

//Hub context stand-in: hands every message sent to a client (connection, method, payload) to onSend
public static class TestHubContext
{
    public static IHubContext<UsbCopyHub> Create(Action<string, string, string> onSend)
    {
        var hubClients = new Mock<IHubClients>();
        hubClients.Setup(clients => clients.Client(It.IsAny<string>())).Returns((string connectionId) =>
        {
            var clientProxy = new Mock<ISingleClientProxy>();
            clientProxy
                .Setup(proxy => proxy.SendCoreAsync(It.IsAny<string>(), It.IsAny<object?[]>(),
                    It.IsAny<CancellationToken>()))
                .Callback((string method, object?[] args, CancellationToken _) =>
                    onSend(connectionId, method, (string)args[0]!))
                .Returns(Task.CompletedTask);
            return clientProxy.Object;
        });

        var hubContext = new Mock<IHubContext<UsbCopyHub>>();
        hubContext.Setup(context => context.Clients).Returns(hubClients.Object);
        return hubContext.Object;
    }
}
