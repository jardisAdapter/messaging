<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Fetches unprocessed events of a topic for one consumer group (Fan-Out mode).
 *
 * LEFT JOIN on the subscription table: events without a subscription row for the
 * group are unprocessed; a row with `processed_at IS NULL` and `attempts < maxAttempts`
 * is retryable. The returned `attempts` is the group's own counter (0 without a row).
 */
final class FetchGroupEvents
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    /**
     * @return array<int, array<string, mixed>>
     */
    public function __invoke(string $topic, string $group): array
    {
        $stmt = $this->connection->getClient()->prepare(
            "SELECT e.id, e.topic, e.payload, e.created_at, COALESCE(s.attempts, 0) AS attempts "
            . "FROM {$this->options->table} e "
            . "LEFT JOIN {$this->options->subscriptionTable} s ON e.id = s.event_id AND s.consumer_group = :group "
            . "WHERE e.topic = :topic "
            . "AND (s.id IS NULL OR (s.processed_at IS NULL AND s.attempts < :max_attempts)) "
            . "ORDER BY e.id ASC LIMIT :batch_size"
        );

        $stmt->bindValue('group', $group, PDO::PARAM_STR);
        $stmt->bindValue('topic', $topic, PDO::PARAM_STR);
        $stmt->bindValue('max_attempts', $this->options->maxAttempts, PDO::PARAM_INT);
        $stmt->bindValue('batch_size', $this->options->batchSize, PDO::PARAM_INT);
        $stmt->execute();

        return $stmt->fetchAll(PDO::FETCH_ASSOC);
    }
}
