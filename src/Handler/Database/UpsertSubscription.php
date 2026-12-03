<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Inserts or overwrites the subscription row of a consumer group (Fan-Out).
 *
 * The dialect-specific statement comes from DialectCapabilities::$subscriptionUpsertSql.
 */
final class UpsertSubscription
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
    ) {
    }

    public function __invoke(
        string $upsertSql,
        int $eventId,
        string $group,
        ?string $processedAt,
        int $attempts,
        ?string $error,
    ): void {
        $stmt = $this->connection->getClient()->prepare($upsertSql);
        $stmt->bindValue('event_id', $eventId, PDO::PARAM_INT);
        $stmt->bindValue('group', $group);
        $stmt->bindValue('processed_at', $processedAt);
        $stmt->bindValue('attempts', $attempts, PDO::PARAM_INT);
        $stmt->bindValue('error', $error);
        $stmt->execute();
    }
}
