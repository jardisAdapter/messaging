<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Re-reads the subscription row of a consumer group and locks it for the worker transaction (Fan-Out).
 *
 * The subscription row is locked, not the event row — groups never block each other. All fetch
 * conditions are checked again (`processed_at IS NULL AND attempts < maxAttempts`); a row locked by
 * another worker is skipped (`FOR UPDATE SKIP LOCKED`). Returns whether the row is locked.
 */
final class LockGroupEvent
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    public function __invoke(int $eventId, string $group): bool
    {
        $stmt = $this->connection->getClient()->prepare(
            "SELECT id FROM {$this->options->subscriptionTable} "
            . "WHERE event_id = :event_id AND consumer_group = :group "
            . "AND processed_at IS NULL AND attempts < :max_attempts "
            . "FOR UPDATE SKIP LOCKED"
        );
        $stmt->bindValue('event_id', $eventId, PDO::PARAM_INT);
        $stmt->bindValue('group', $group);
        $stmt->bindValue('max_attempts', $this->options->maxAttempts, PDO::PARAM_INT);
        $stmt->execute();

        return $stmt->fetchColumn() !== false;
    }
}
