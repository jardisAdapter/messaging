<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Integration\Consumer;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnection;
use JardisAdapter\Messaging\Consumer\DatabaseConsumer;
use JardisAdapter\Messaging\Publisher\DatabasePublisher;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Database transport against a real PostgreSQL (service `postgres` in support/docker-compose.yml).
 *
 * Covers: the shipped PostgreSQL schema file runs, the publisher's INSERT and the
 * consumer's SELECT/UPDATE/upsert run on PostgreSQL, and a failing handler concerns
 * only its own row — the next row is processed in the same consume() run.
 */
class DatabasePostgresConsumerTest extends TestCase
{
    private const SCHEMA_FILE = __DIR__ . '/../../../src/Schema/domain_events.postgres.sql';

    private DatabaseConnection $connection;
    private PDO $pdo;

    protected function setUp(): void
    {
        $dsn = sprintf(
            'pgsql:host=%s;port=5432;dbname=%s',
            $_ENV['POSTGRES_HOST'] ?? getenv('POSTGRES_HOST') ?: 'postgres',
            $_ENV['POSTGRES_DB'] ?? getenv('POSTGRES_DB') ?: 'messaging',
        );

        $this->connection = new DatabaseConnection(
            $dsn,
            $_ENV['POSTGRES_USER'] ?? getenv('POSTGRES_USER') ?: 'messaging',
            $_ENV['POSTGRES_PASSWORD'] ?? getenv('POSTGRES_PASSWORD') ?: 'messaging',
        );
        $this->connection->connect();
        $this->pdo = $this->connection->getClient();

        $this->pdo->exec('DROP TABLE IF EXISTS domain_event_subscriptions, domain_events');
        $this->applySchema();
    }

    protected function tearDown(): void
    {
        $this->connection->connect();
        $this->connection->getClient()->exec('DROP TABLE IF EXISTS domain_event_subscriptions, domain_events');
        $this->connection->disconnect();
    }

    public function testSchemaFileRunsAndIsIdempotent(): void
    {
        // setUp() applied it once already; IF NOT EXISTS makes a second run harmless.
        $this->applySchema();

        $columns = $this->pdo->query(
            "SELECT table_name, column_name FROM information_schema.columns "
            . "WHERE table_name IN ('domain_events', 'domain_event_subscriptions') "
            . "ORDER BY table_name, ordinal_position"
        )->fetchAll(PDO::FETCH_ASSOC);

        $byTable = [];
        foreach ($columns as $column) {
            $byTable[$column['table_name']][] = $column['column_name'];
        }

        $this->assertSame(
            ['id', 'topic', 'payload', 'created_at', 'processed_at', 'attempts', 'last_error'],
            $byTable['domain_events'] ?? []
        );
        $this->assertSame(
            ['id', 'event_id', 'consumer_group', 'processed_at', 'attempts', 'last_error'],
            $byTable['domain_event_subscriptions'] ?? []
        );
    }

    /**
     * @return array<string, array{0: string|null, 1: bool}>
     */
    public static function failureModes(): array
    {
        return [
            'point-to-point, handler returns false' => [null, false],
            'point-to-point, handler throws' => [null, true],
            'fan-out group, handler returns false' => ['email-service', false],
            'fan-out group, handler throws' => ['email-service', true],
        ];
    }

    #[DataProvider('failureModes')]
    public function testFirstMessageFailsSecondIsProcessed(?string $group, bool $throw): void
    {
        $options = new DatabaseTransportOptions(pollingIntervalMs: 0, maxAttempts: 3);

        $publisher = new DatabasePublisher($this->connection, $options);
        $this->assertTrue($publisher->publish('OrderCreated', '{"order": 1}'));
        $this->assertTrue($publisher->publish('OrderCreated', '{"order": 2}'));

        $ids = $this->pdo->query('SELECT id FROM domain_events ORDER BY id')->fetchAll(PDO::FETCH_COLUMN);
        $this->assertCount(2, $ids);
        [$firstId, $secondId] = array_map('intval', $ids);

        $consumer = new DatabaseConsumer($this->connection, $options);

        $received = [];
        $consumer->consume(
            'OrderCreated',
            function (string $message) use (&$received, $consumer, $throw): bool {
                $received[] = $message;
                if (count($received) > 10) {
                    $consumer->stop(); // safety net against a regression into an endless loop
                }
                if ($message === '{"order": 1}') {
                    if ($throw) {
                        throw new \RuntimeException('order 1 broken');
                    }
                    return false;
                }
                $consumer->stop();
                return true;
            },
            $group !== null ? ['group' => $group] : []
        );

        $this->assertSame(['{"order": 1}', '{"order": 2}'], $received);

        $first = $this->stateOf($firstId, $group);
        $this->assertSame(1, (int) $first['attempts']);
        $this->assertSame($throw ? 'order 1 broken' : 'Handler returned false', $first['last_error']);
        $this->assertNull($first['processed_at']);

        $second = $this->stateOf($secondId, $group);
        $this->assertNotNull($second['processed_at']);
        $this->assertNull($second['last_error']);
    }

    #[DataProvider('failureModes')]
    public function testFailingMessageIsRetriedUntilMaxAttempts(?string $group, bool $throw): void
    {
        $options = new DatabaseTransportOptions(pollingIntervalMs: 0, maxAttempts: 2);

        $publisher = new DatabasePublisher($this->connection, $options);
        $publisher->publish('OrderCreated', '{"order": 1}');
        $firstId = (int) $this->pdo->query('SELECT MAX(id) FROM domain_events')->fetchColumn();

        $consumer = new DatabaseConsumer($this->connection, $options);

        $received = [];
        $consumer->consume(
            'OrderCreated',
            function (string $message) use (&$received, $consumer, $publisher, $throw): bool {
                $received[] = $message;
                if (count($received) > 10) {
                    $consumer->stop(); // safety net against a regression into an endless loop
                }
                if ($message === '{"order": 1}') {
                    if (count($received) === 2) {
                        // Last allowed attempt: the next poll must return only the sentinel.
                        $publisher->publish('OrderCreated', '{"sentinel": true}');
                    }
                    if ($throw) {
                        throw new \RuntimeException('order 1 broken');
                    }
                    return false;
                }
                $consumer->stop();
                return true;
            },
            $group !== null ? ['group' => $group] : []
        );

        $this->assertSame(['{"order": 1}', '{"order": 1}', '{"sentinel": true}'], $received);

        $first = $this->stateOf($firstId, $group);
        $this->assertSame(2, (int) $first['attempts']);
        $this->assertNull($first['processed_at']);
    }

    private function applySchema(): void
    {
        $sql = file_get_contents(self::SCHEMA_FILE);
        $this->assertIsString($sql);
        $this->pdo->exec($sql);
    }

    /**
     * @return array{attempts: int|string, last_error: string|null, processed_at: string|null}
     */
    private function stateOf(int $eventId, ?string $group): array
    {
        if ($group === null) {
            $stmt = $this->pdo->prepare('SELECT attempts, last_error, processed_at FROM domain_events WHERE id = ?');
            $stmt->execute([$eventId]);
        } else {
            $stmt = $this->pdo->prepare(
                'SELECT attempts, last_error, processed_at FROM domain_event_subscriptions '
                . 'WHERE event_id = ? AND consumer_group = ?'
            );
            $stmt->execute([$eventId, $group]);
        }

        $row = $stmt->fetch(PDO::FETCH_ASSOC);
        $this->assertIsArray($row, "No state row for event {$eventId}");

        return $row;
    }
}
