<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Records a failed attempt for a consumer group (Fan-Out): `attempts` + 1, `last_error`.
 *
 * Atomic SQL increment (no read-modify-write); a missing subscription row is created
 * with `attempts` = 1. The dialect-specific statement comes from
 * DialectCapabilities::$attemptUpsertSql.
 */
final class IncrementGroupAttempts
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
    ) {
    }

    public function __invoke(string $attemptUpsertSql, int $eventId, string $group, string $error): void
    {
        $stmt = $this->connection->getClient()->prepare($attemptUpsertSql);
        $stmt->bindValue('event_id', $eventId, PDO::PARAM_INT);
        $stmt->bindValue('group', $group);
        $stmt->bindValue('error', $error);
        $stmt->execute();
    }
}
