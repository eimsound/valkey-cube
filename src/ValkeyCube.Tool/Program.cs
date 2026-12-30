using ValkeyCube.Protocol;
using ValkeyCube.Storage;

if (args.Length == 0 || args[0] is "--help" or "-h" or "help")
{
    Console.WriteLine(
        $"{ValkeyToolContract.BinaryName} (contract v{ValkeyToolContract.ContractVersion}, Valkey >= {ValkeyToolContract.SupportedValkeyMinimumVersion})");
    Console.WriteLine($"Usage: {ValkeyToolContract.BinaryName} <{ValkeyToolContract.SubcommandCapture}|{ValkeyToolContract.SubcommandUpload}|{ValkeyToolContract.SubcommandRestore}> [options]");
    Console.WriteLine($"Manifest: {StorageContract.ExpectedManifestFileName}");
    return 0;
}

if (args[0] is "--version" or "version")
{
    Console.WriteLine($"{ValkeyToolContract.BinaryName} contract-v{ValkeyToolContract.ContractVersion}");
    return 0;
}

Console.Error.WriteLine($"Unknown or unimplemented subcommand '{args[0]}'.");
return 2;
