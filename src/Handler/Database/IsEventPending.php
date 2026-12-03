<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Re-reads an event row by primary key under the session lock, without a row lock (Point-to-Point).
 *
 * All fetch conditions are checked again (`processed_at IS NULL AND attempts < maxAttempts`): another
 * worker may have finished the event between the fetch and the lock. Returns whether it is still pending.
 */
final class IsEventPending
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    public function __invoke(int $eventId): bool
    {
        $stmt = $this->connection->getClient()->prepare(
            "SELECT id FROM {$this->options->table} "
            . "WHERE id = :id AND processed_at IS NULL AND attempts < :max_attempts"
        );
        $stmt->bindValue('id', $eventId, PDO::PARAM_INT);
        $stmt->bindValue('max_attempts', $this->options->maxAttempts, PDO::PARAM_INT);
        $stmt->execute();

        return $stmt->fetchColumn() !== false;
    }
}
