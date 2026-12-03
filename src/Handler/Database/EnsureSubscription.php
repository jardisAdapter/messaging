<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Creates the pending subscription row of a consumer group if it does not exist (Fan-Out, worker transaction).
 *
 * Runs before the worker transaction begins, so the row the worker then locks always exists — a locking
 * read of a missing row would take a gap lock on MariaDB and let two workers deadlock on the insert.
 * The dialect-specific statement (`INSERT IGNORE` / `ON CONFLICT DO NOTHING`) comes from SelectDialectStrategy.
 */
final class EnsureSubscription
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly string $insertSql,
    ) {
    }

    public function __invoke(int $eventId, string $group): void
    {
        $stmt = $this->connection->getClient()->prepare($this->insertSql);
        $stmt->bindValue('event_id', $eventId, PDO::PARAM_INT);
        $stmt->bindValue('group', $group);
        $stmt->execute();
    }
}
