<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use DateTimeImmutable;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Marks an event as processed (Point-to-Point): soft delete (`processed_at`) or hard delete.
 */
final class MarkEventProcessed
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    public function __invoke(int $eventId): void
    {
        $pdo = $this->connection->getClient();
        $table = $this->options->table;

        if ($this->options->deleteAfterProcessing) {
            $stmt = $pdo->prepare("DELETE FROM {$table} WHERE id = :id");
        } else {
            $stmt = $pdo->prepare("UPDATE {$table} SET processed_at = :processed_at WHERE id = :id");
            $stmt->bindValue('processed_at', (new DateTimeImmutable())->format('Y-m-d H:i:s.u'));
        }

        $stmt->bindValue('id', $eventId, PDO::PARAM_INT);
        $stmt->execute();
    }
}
