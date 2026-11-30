using DbRelay.MySql;
using MySqlConnector;

namespace DbRelay;

/// <summary>
/// Registers DbRelay's MariaDB storage provider. MariaDB uses the MySQL provider from <c>DbRelay.MySql</c>: both databases share
/// the wire protocol, the MySqlConnector driver and the SQL DbRelay needs. These methods do exactly what
/// <see cref="MySqlDbRelayBuilderExtensions.UseMySql(DbRelayBuilder, string, Action{MySqlOutboxOptions}?)"/> does.
/// </summary>
public static class MariaDbDbRelayBuilderExtensions
{
    /// <summary>
    /// Stores outbox messages in MariaDB, using <paramref name="connectionString"/> for the connections DbRelay owns
    /// (dispatching, standalone enqueue, administration and schema creation). Transactional enqueue always uses the caller's
    /// <see cref="MySqlConnection"/> and <see cref="MySqlTransaction"/>.
    /// </summary>
    /// <param name="relay">The DbRelay builder.</param>
    /// <param name="connectionString">The MySqlConnector connection string for the MariaDB server.</param>
    /// <param name="configure">Optionally configures the schema (database), table name and command timeout.</param>
    /// <returns>The builder.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="relay"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The connection string is empty, or the schema or table name is not a safe identifier.</exception>
    /// <exception cref="ArgumentOutOfRangeException">The command timeout is out of range.</exception>
    public static DbRelayBuilder UseMariaDb(this DbRelayBuilder relay, string connectionString, Action<MySqlOutboxOptions>? configure = null) =>
        relay.UseMySql(connectionString, configure);

    /// <summary>
    /// Stores outbox messages in MariaDB, using <paramref name="connectionFactory"/> to create the connections DbRelay owns
    /// (dispatching, standalone enqueue, administration and schema creation). Transactional enqueue always uses the caller's
    /// <see cref="MySqlConnection"/> and <see cref="MySqlTransaction"/>.
    /// </summary>
    /// <param name="relay">The DbRelay builder.</param>
    /// <param name="connectionFactory">
    /// Returns a new, unopened <see cref="MySqlConnection"/> each time it is called. DbRelay opens and disposes it.
    /// </param>
    /// <param name="configure">Optionally configures the schema (database), table name and command timeout.</param>
    /// <returns>The builder.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="relay"/> or <paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The schema or table name is not a safe identifier.</exception>
    /// <exception cref="ArgumentOutOfRangeException">The command timeout is out of range.</exception>
    public static DbRelayBuilder UseMariaDb(
        this DbRelayBuilder relay,
        Func<IServiceProvider, MySqlConnection> connectionFactory,
        Action<MySqlOutboxOptions>? configure = null) =>
        relay.UseMySql(connectionFactory, configure);
}
