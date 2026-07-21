using Bedrock;
using Silo;

namespace Ferry;

/// <summary>Keeps files in memory, per tenant. For tests and small single-instance use.</summary>
public sealed class InMemoryFerryFileStore(ITenantContext tenant) : IFerryFileStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, (string Tenant, byte[] Bytes)> _files = [];

    public async Task<string> SaveAsync(string fileName, string contentType, Stream content, CancellationToken ct)
    {
        using var ms = new MemoryStream();
        await content.CopyToAsync(ms, ct);
        var id = Guid.NewGuid().ToString("N");
        lock (_gate) _files[id] = (tenant.RequireTenantId(), ms.ToArray());
        return id;
    }

    public Task<Stream?> OpenReadAsync(string fileRef, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult<Stream?>(_files.TryGetValue(fileRef, out var f) && (tenant.IsSystem || f.Tenant == tenant.TenantId) ? new MemoryStream(f.Bytes, writable: false) : null);
    }

    public Task DeleteAsync(string fileRef, CancellationToken ct)
    {
        lock (_gate) if (_files.TryGetValue(fileRef, out var f) && (tenant.IsSystem || f.Tenant == tenant.TenantId)) _files.Remove(fileRef);
        return Task.CompletedTask;
    }

    /// <summary>Test helper: seeds an input file.</summary>
    public string Put(string content) { using var s = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(content)); return SaveAsync("in", "text/plain", s, default).GetAwaiter().GetResult(); }
}

/// <summary>Files as Silo objects (malware-scanned on upload, encrypted/durable per Silo's configuration). The file reference is the Silo object id.</summary>
public sealed class SiloFerryFileStore(ISilo silo) : IFerryFileStore
{
    public async Task<string> SaveAsync(string fileName, string contentType, Stream content, CancellationToken ct)
        => (await silo.UploadAsync(new UploadRequest { FileName = fileName, ContentType = contentType, OwnerTags = [new OwnerRef("ferry", "job-file")] }, content, ct)).Id.ToString();

    public async Task<Stream?> OpenReadAsync(string fileRef, CancellationToken ct)
        => Guid.TryParse(fileRef, out var id) && await silo.OpenReadAsync(id, ct) is { } r ? r.Content : null;

    public async Task DeleteAsync(string fileRef, CancellationToken ct)
    {
        if (!Guid.TryParse(fileRef, out var id)) return;
        try { await silo.PurgeAsync(id, ct); } catch (Exception ex) when (ex is not OperationCanceledException) { /* already gone */ }
    }
}
