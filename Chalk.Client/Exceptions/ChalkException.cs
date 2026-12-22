namespace Chalk.Exceptions;

/// <summary>
/// Base class for all Chalk exceptions.
/// </summary>
public abstract class ChalkException : Exception
{
    protected ChalkException(string message) : base(message) { }
    protected ChalkException(string message, Exception innerException) : base(message, innerException) { }
}

/// <summary>
/// Exception for client-side errors (configuration, serialization, etc).
/// </summary>
public class ClientException : ChalkException
{
    public ClientException(string message) : base(message) { }
    public ClientException(string message, Exception innerException) : base(message, innerException) { }
}

/// <summary>
/// Exception for server-side errors (HTTP errors, API errors).
/// </summary>
public class ServerException : ChalkException
{
    public int StatusCode { get; }
    public string? ErrorCode { get; }
    public string? ErrorMessage { get; }

    internal static ChalkException ForOnlineQuery(ChalkException error, string body, string? branch)
    {
        if (error is not ServerException { StatusCode: 503 } server || !string.IsNullOrEmpty(branch))
            return error;

        const string hint = "The query engine is temporarily unavailable. It may be scaling back up after a period of inactivity. Retry your query in a few seconds.";
        var bytes = System.Text.Encoding.UTF8.GetBytes(body[..Math.Min(body.Length, 512)]);
        var prefix = System.Text.Encoding.UTF8.GetString(bytes, 0, Math.Min(bytes.Length, 512));
        if (prefix.Contains(hint, StringComparison.OrdinalIgnoreCase) ||
            !(prefix.Contains("no healthy upstream", StringComparison.OrdinalIgnoreCase) ||
              prefix.Contains("upstream connect error", StringComparison.OrdinalIgnoreCase)))
            return error;

        var message = $"{hint} {server.ErrorMessage ?? body}";
        return server.ErrorCode == null
            ? new ServerException(server.StatusCode, message)
            : new ServerException(server.StatusCode, server.ErrorCode, message);
    }

    public ServerException(int statusCode, string message) : base(message)
    {
        StatusCode = statusCode;
    }

    public ServerException(int statusCode, string? errorCode, string? errorMessage)
        : base($"Server error {statusCode}: {errorCode} - {errorMessage}")
    {
        StatusCode = statusCode;
        ErrorCode = errorCode;
        ErrorMessage = errorMessage;
    }
}
