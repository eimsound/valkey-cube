using System.Runtime.InteropServices;
using ValkeyCube.Tool;

using var cancellation = new CancellationTokenSource();
void Cancel(PosixSignalContext context)
{
    context.Cancel = true;
    cancellation.Cancel();
}

using var interrupt = PosixSignalRegistration.Create(PosixSignal.SIGINT, Cancel);
using var terminate = PosixSignalRegistration.Create(PosixSignal.SIGTERM, Cancel);
return await ValkeyToolCli.RunAsync(args, Console.Out, Console.Error, cancellation.Token);
