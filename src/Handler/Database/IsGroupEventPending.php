<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Re-reads an event of a consumer group by primary key under the session lock, without a row lock (Fan-Out).
 *
 * A missing subscription row means pending; an existing one is checked again
 * (`processed_at IS NULL AND attempts < maxAttempts`). Returns whether the event is still pending for the group.
 */
final class IsGroupEventPending
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    public function __invoke(int $eventId, string $group): bool
    {
        $stmt = $this->connection->getClient()->prepare(
            "SELECT e.id FROM {$this->options->table} e "
            . "LEFT JOIN {$this->options->subscriptionTable} s ON e.id = s.event_id AND s.consumer_group = :group "
            . "WHERE e.id = :id "
            . "AND (s.id IS NULL OR (s.processed_at IS NULL AND s.attempts < :max_attempts))"
        );
        $stmt->bindValue('group', $group, PDO::PARAM_STR);
        $stmt->bindValue('id', $eventId, PDO::PARAM_INT);
        $stmt->bindValue('max_attempts', $this->options->maxAttempts, PDO::PARAM_INT);
        $stmt->execute();

        return $stmt->fetchColumn() !== false;
    }
}
