<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Data\DatabaseDialect;
use JardisAdapter\Messaging\Data\DialectCapabilities;

/**
 * Selects the dialect-specific building blocks — the one branch over the dialect.
 *
 * - MySQL/MariaDB: INSERT ... ON DUPLICATE KEY UPDATE
 * - PostgreSQL/SQLite: INSERT ... ON CONFLICT ... DO UPDATE
 */
final class SelectDialectStrategy
{
    public function __invoke(DatabaseDialect $dialect, string $subscriptionTable): DialectCapabilities
    {
        $insert = "INSERT INTO {$subscriptionTable} (event_id, consumer_group, processed_at, attempts, last_error) ";

        return match ($dialect) {
            DatabaseDialect::Mysql => new DialectCapabilities(
                subscriptionUpsertSql: $insert
                    . "VALUES (:event_id, :group, :processed_at, :attempts, :error) "
                    . "ON DUPLICATE KEY UPDATE processed_at = VALUES(processed_at), "
                    . "attempts = VALUES(attempts), last_error = VALUES(last_error)",
                attemptUpsertSql: $insert
                    . "VALUES (:event_id, :group, NULL, 1, :error) "
                    . "ON DUPLICATE KEY UPDATE attempts = attempts + 1, last_error = VALUES(last_error)",
            ),
            DatabaseDialect::Pgsql, DatabaseDialect::Sqlite => new DialectCapabilities(
                subscriptionUpsertSql: $insert
                    . "VALUES (:event_id, :group, :processed_at, :attempts, :error) "
                    . "ON CONFLICT(event_id, consumer_group) DO UPDATE SET "
                    . "processed_at = excluded.processed_at, attempts = excluded.attempts, "
                    . "last_error = excluded.last_error",
                attemptUpsertSql: $insert
                    . "VALUES (:event_id, :group, NULL, 1, :error) "
                    . "ON CONFLICT(event_id, consumer_group) DO UPDATE SET "
                    . "attempts = {$subscriptionTable}.attempts + 1, last_error = excluded.last_error",
            ),
        };
    }
}
