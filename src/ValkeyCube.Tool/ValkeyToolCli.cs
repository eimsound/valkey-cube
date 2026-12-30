using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Text.Json;
using Amazon.Runtime;
using ValkeyCube.Protocol;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Tool;

public static class ValkeyToolCli
{
    public static async Task<int> RunAsync(string[] args, TextWriter stdout, TextWriter stderr, CancellationToken ct = default)
    {
        try
        {
            ct.ThrowIfCancellationRequested();
            if (args is [] or ["--help" or "-h" or "help"])
            {
                await stdout.WriteLineAsync($"""
                    {BinaryName} (contract v{ContractVersion}, Valkey >= {SupportedValkeyMinimumVersion})
                    Usage: {BinaryName} <command> {VersionFlag} {ContractVersion} [options]
                      {SubcommandCapture} {EndpointFlag} host:port {MaxBytesFlag} bytes {ShardIdFlag} id {RdbPathFlag} path
                        [{UsernameFlag} name {PasswordFileFlag} path] [{TlsCaFlag} bundle [{TlsCertFlag} cert {TlsKeyFlag} key] [{TlsServerNameFlag} name]]
                        [{ValkeyVersionFlag} version] [{IdleTimeoutSecondsFlag} seconds] [{TotalTimeoutSecondsFlag} seconds]
                        [{SlotsFlag} ranges] [{ObjectKeyFlag} filename] [{ManifestPathFlag} path {BackupUidFlag} uid {TargetUidFlag} uid]
                      {SubcommandUpload} {ManifestPathFlag} path [{PartSizeFlag} bytes] [{MaxConcurrencyFlag} count] [{ResultPathFlag} path]
                      {SubcommandRestore} {ShardIdFlag} id {RdbPathFlag} spool {DataDirectoryFlag} path {AppendOnlyFlag} true|false [{ExpectedManifestSha256Flag} hash]
                    S3 options for upload and restore:
                      {S3BucketFlag} bucket {S3PrefixFlag} prefix [{S3EndpointFlag} uri] [{S3RegionFlag} region]
                      [{S3ForcePathStyleFlag} true|false] [{S3CredentialsFileFlag} file-or-directory]
                    """);
                return (int)ValkeyToolExitCode.Success;
            }
            if (args is ["--version" or "version"])
            {
                await stdout.WriteLineAsync($"{BinaryName} contract-v{ContractVersion}");
                return (int)ValkeyToolExitCode.Success;
            }

            var options = new ToolOptions(args);
            switch (args[0])
            {
                case SubcommandCapture:
                    await CaptureCommand.RunAsync(options.Capture(), ct);
                    break;
                case SubcommandUpload:
                    await StorageCommands.UploadAsync(options.Upload(), stdout, ct);
                    break;
                case SubcommandRestore:
                    if (!await StorageCommands.RestoreAsync(options.Restore(), ct))
                    {
                        await stderr.WriteLineAsync("Existing data does not match the requested restore");
                        return (int)ValkeyToolExitCode.RestoreConflict;
                    }
                    break;
                default:
                    throw new ArgumentException("Unknown subcommand");
            }
            return (int)ValkeyToolExitCode.Success;
        }
        catch (Exception error)
        {
            // Multipart failure can also carry an abort failure. Report the original cause.
            var cause = error is AggregateException aggregate && aggregate.Flatten().InnerExceptions is { Count: > 0 } causes
                ? causes[0] : error;
            var code = ct.IsCancellationRequested ? ValkeyToolExitCode.Cancelled : cause switch
            {
                OperationCanceledException or TimeoutException => ValkeyToolExitCode.Timeout,
                Resp3ProtocolException or Resp3ServerException or AmbiguousCommandOutcomeException => ValkeyToolExitCode.Protocol,
                AuthenticationException or SocketException or EndOfStreamException or IOException { InnerException: SocketException }
                    when args is [SubcommandCapture, ..] => ValkeyToolExitCode.Protocol,
                InvalidDataException or JsonException or OverflowException => ValkeyToolExitCode.Integrity,
                AmazonServiceException or AmazonClientException or HttpRequestException or IOException or
                    SocketException or AuthenticationException or UnauthorizedAccessException => ValkeyToolExitCode.Storage,
                ArgumentException or CryptographicException => ValkeyToolExitCode.Usage,
                _ => ValkeyToolExitCode.Failure
            };
            await stderr.WriteLineAsync($"{BinaryName}: {code}: {cause.Message}");
            return (int)code;
        }
    }

    internal static async Task<BackupManifest> ReadManifestAsync(string path, CancellationToken ct)
    {
        await using var input = File.OpenRead(path);
        var manifest = await JsonSerializer.DeserializeAsync(input, ProtocolJsonContext.Default.BackupManifest, ct);
        if (manifest == null || manifest.ContractVersion != ContractVersion ||
            string.IsNullOrWhiteSpace(manifest.BackupUid) || string.IsNullOrWhiteSpace(manifest.TargetUid) ||
            manifest.Shards.Any(s => s == null))
            throw new InvalidDataException("Invalid backup manifest");
        return manifest;
    }
}
