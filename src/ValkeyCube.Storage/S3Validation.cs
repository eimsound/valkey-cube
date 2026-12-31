using System.Text;
using Amazon.Runtime;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Storage;

public static class S3Validation
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    public static bool TryEndpoint(string? value, out Uri? endpoint)
    {
        endpoint = null;
        if (value == null) return true;
        if (value.Any(char.IsWhiteSpace) || !Uri.TryCreate(value, UriKind.Absolute, out var uri) || !uri.IsWellFormedOriginalString() ||
            uri.Scheme is not ("http" or "https") || uri.Host.Length == 0 ||
            uri.Query.Length != 0 || uri.Fragment.Length != 0 || uri.UserInfo.Length != 0) return false;

        // Uri.UserInfo also returns an empty string for an explicit empty user (https://@host).
        if (value.StartsWith(uri.Scheme + "://@", StringComparison.OrdinalIgnoreCase)) return false;
        endpoint = uri;
        return true;
    }

    public static bool IsCredentialKey(string name) =>
        name is S3AccessKeyIdSecretKey or S3SecretAccessKeySecretKey or S3SessionTokenSecretKey;

    public static AWSCredentials? Credentials(IDictionary<string, byte[]>? data)
    {
        // A dedicated Secret must not contain ACLs, TLS keys or other unrelated material.
        if (data == null || !data.Keys.All(IsCredentialKey)) return null;
        string? Read(string name) => data.TryGetValue(name, out var bytes) && bytes != null
            ? StrictUtf8.GetString(bytes).TrimEnd('\r', '\n') : null;
        try
        {
            var access = Read(S3AccessKeyIdSecretKey);
            var secret = Read(S3SecretAccessKeySecretKey);
            var token = Read(S3SessionTokenSecretKey);
            if (string.IsNullOrWhiteSpace(access) || string.IsNullOrWhiteSpace(secret)) return null;
            return string.IsNullOrEmpty(token) ? new BasicAWSCredentials(access, secret)
                : new SessionAWSCredentials(access, secret, token);
        }
        catch (DecoderFallbackException)
        {
            return null;
        }
    }
}
