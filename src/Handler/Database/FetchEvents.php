<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Fetches unprocessed events of a topic (Point-to-Point mode).
 *
 * Unprocessed = `processed_at IS NULL` and `attempts < maxAttempts`, oldest first, at most `batchSize`.
 */
final class FetchEvents
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    /**
     * @return array<int, array<string, mixed>>
     */
    public function __invoke(string $topic): array
    {
        $stmt = $this->connection->getClient()->prepare(
            "SELECT id, topic, payload, created_at, attempts "
            . "FROM {$this->options->table} "
            . "WHERE topic = :topic AND processed_at IS NULL AND attempts < :max_attempts "
            . "ORDER BY id ASC LIMIT :batch_size"
        );

        $stmt->bindValue('topic', $topic, PDO::PARAM_STR);
        $stmt->bindValue('max_attempts', $this->options->maxAttempts, PDO::PARAM_INT);
        $stmt->bindValue('batch_size', $this->options->batchSize, PDO::PARAM_INT);
        $stmt->execute();

        return $stmt->fetchAll(PDO::FETCH_ASSOC);
    }
}
