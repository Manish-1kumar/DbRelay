using DbRelay.MySql.Internal;
using DbRelay.Storage;
using DbRelay.Storage.Conformance;
using Microsoft.Extensions.DependencyInjection;
using MySqlConnector;
using static DbRelay.MySql.Tests.MySqlTestHelpers;

namespace DbRelay.MySql.Tests;

/// <summary>
/// The <c>DbRelay.MariaDb</c> package: <c>UseMariaDb</c> registers the MySQL provider, with the same validation. The database test
/// runs against whichever server <c>DBRELAY_TEST_MYSQL</c> names; the MariaDB CI jobs point it at MariaDB.
/// </summary>
public sealed class MariaDbRegistrationTests(MySqlFixture fixture)
{
    private const string AnyConnectionString = "Server=localhost;User ID=x;Password=y";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static ServiceProvider Build(Action<DbRelayBuilder> useStorage)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbRelay(relay =>
        {
            useStorage(relay);
            relay.DisableDispatcher();
        });
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
    }

    [Fact]
    public void UseMariaDb_registers_the_MySql_provider()
    {
        using var fromString = Build(relay => relay.UseMariaDb(AnyConnectionString));
        Assert.IsType<MySqlOutboxStore>(fromString.GetRequiredService<IOutboxStore>());
        Assert.IsType<MySqlOutboxSchemaManager>(fromString.GetRequiredService<IOutboxSchemaManager>());

        using var fromFactory = Build(relay => relay.UseMariaDb(_ => new MySqlConnection(AnyConnectionString)));
        Assert.IsType<MySqlOutboxStore>(fromFactory.GetRequiredService<IOutboxStore>());
        Assert.IsType<MySqlOutboxSchemaManager>(fromFactory.GetRequiredService<IOutboxSchemaManager>());
    }

    [Fact]
    public void UseMariaDb_validates_its_arguments_like_UseMySql()
    {
        Assert.Throws<ArgumentNullException>(() => ((DbRelayBuilder)null!).UseMariaDb(AnyConnectionString));
        Assert.Throws<ArgumentException>(() => Build(relay => relay.UseMariaDb(" ")));
        Assert.Throws<ArgumentNullException>(() => Build(relay => relay.UseMariaDb((Func<IServiceProvider, MySqlConnection>)null!)));

        var table = Assert.Throws<ArgumentException>(() => Build(relay => relay.UseMariaDb(AnyConnectionString, o => o.TableName = "a`b")));
        Assert.Equal("MySqlOutboxOptions.TableName", table.ParamName);
        var schema = Assert.Throws<ArgumentException>(() => Build(relay => relay.UseMariaDb(AnyConnectionString, o => o.Schema = "x; DROP TABLE y")));
        Assert.Equal("MySqlOutboxOptions.Schema", schema.ParamName);
        Assert.Throws<ArgumentOutOfRangeException>(() => Build(relay => relay.UseMariaDb(AnyConnectionString, o => o.CommandTimeout = TimeSpan.Zero)));
    }

    [Fact]
    public async Task UseMariaDb_creates_the_schema_and_its_messages_can_be_claimed()
    {
        Assert.SkipWhen(fixture.SkipReason is not null, fixture.SkipReason ?? string.Empty);
        var schemaName = NewSchemaName();
        await CreateSchemaAsync(fixture, schemaName);
        try
        {
            await using var services = Build(relay => relay.UseMariaDb(fixture.ConnectionString, o => o.Schema = schemaName));
            await services.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);

            var outbox = services.GetRequiredService<IOutbox>();
            var plain = await outbox.EnqueueStandaloneAsync(new TestMessage("plain"), cancellationToken: Ct);
            var keyed = await outbox.EnqueueStandaloneAsync(new TestMessage("keyed"), new EnqueueOptions { OrderingKey = "k" }, Ct);

            var token = Guid.NewGuid();
            var claimed = await services.GetRequiredService<IOutboxStore>()
                .ClaimAsync(new ClaimRequest(10, TimeSpan.FromMinutes(5), token, "mariadb-registration"), Ct);

            Assert.Equal(new[] { plain, keyed }.Order(), claimed.Select(m => m.Id).Order());
        }
        finally
        {
            await DropSchemaAsync(fixture, schemaName);
        }
    }
}
