<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Re-reads an event row by primary key and locks it for the worker transaction (Point-to-Point).
 *
 * All fetch conditions are checked again (`processed_at IS NULL AND attempts < maxAttempts`);
 * a row locked by another worker is skipped (`FOR UPDATE SKIP LOCKED`). Returns whether the row is locked.
 */
final class LockEvent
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
            . "WHERE id = :id AND processed_at IS NULL AND attempts < :max_attempts "
            . "FOR UPDATE SKIP LOCKED"
        );
        $stmt->bindValue('id', $eventId, PDO::PARAM_INT);
        $stmt->bindValue('max_attempts', $this->options->maxAttempts, PDO::PARAM_INT);
        $stmt->execute();

        return $stmt->fetchColumn() !== false;
    }
}
