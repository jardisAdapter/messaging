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
 * Database transport against a real MariaDB (service `mariadb` in support/docker-compose.yml).
 *
 * Covers: the shipped MySQL/MariaDB schema file runs twice, the publisher's INSERT and the
 * consumer's SELECT/UPDATE/upsert (`ON DUPLICATE KEY UPDATE`) run on MariaDB in both modes,
 * and a failing handler counts `attempts` for its own row only.
 */
class DatabaseMariaDbConsumerTest extends TestCase
{
    private const SCHEMA_FILE = __DIR__ . '/../../../resources/sql/mysql.sql';

    private DatabaseConnection $connection;
    private PDO $pdo;

    protected function setUp(): void
    {
        $dsn = sprintf(
            'mysql:host=%s;port=3306;dbname=%s;charset=utf8mb4',
            $_ENV['MARIADB_HOST'] ?? getenv('MARIADB_HOST') ?: 'mariadb',
            $_ENV['MARIADB_DATABASE'] ?? getenv('MARIADB_DATABASE') ?: 'messaging',
        );

        $this->connection = new DatabaseConnection(
            $dsn,
            $_ENV['MARIADB_USER'] ?? getenv('MARIADB_USER') ?: 'messaging',
            $_ENV['MARIADB_PASSWORD'] ?? getenv('MARIADB_PASSWORD') ?: 'messaging',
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
            "SELECT table_name AS tbl, column_name AS col FROM information_schema.columns "
            . "WHERE table_schema = DATABASE() "
            . "AND table_name IN ('domain_events', 'domain_event_subscriptions') "
            . "ORDER BY table_name, ordinal_position"
        )->fetchAll(PDO::FETCH_ASSOC);

        $byTable = [];
        foreach ($columns as $column) {
            $byTable[$column['tbl']][] = $column['col'];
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

    public function testPointToPointProcessesEachEventAndMarksIt(): void
    {
        $options = new DatabaseTransportOptions(pollingIntervalMs: 0);
        $publisher = new DatabasePublisher($this->connection, $options);
        $this->assertTrue($publisher->publish('OrderCreated', '{"order": 1}'));
        $this->assertTrue($publisher->publish('OrderCreated', '{"order": 2}'));

        $consumer = new DatabaseConsumer($this->connection, $options);
        $received = [];
        $consumer->consume('OrderCreated', function (string $message) use (&$received, $consumer): bool {
            $received[] = $message;
            if (count($received) >= 2) {
                $consumer->stop();
            }
            return true;
        });

        $this->assertSame(['{"order": 1}', '{"order": 2}'], $received);

        $open = (int) $this->pdo->query('SELECT COUNT(*) FROM domain_events WHERE processed_at IS NULL')
            ->fetchColumn();
        $this->assertSame(0, $open);
    }

    public function testFanOutEveryGroupProcessesTheEventOnce(): void
    {
        $options = new DatabaseTransportOptions(pollingIntervalMs: 0);
        $publisher = new DatabasePublisher($this->connection, $options);
        $this->assertTrue($publisher->publish('InvoiceCreated', '{"invoice": 7}'));
        $eventId = (int) $this->pdo->query('SELECT MAX(id) FROM domain_events')->fetchColumn();

        foreach (['email-service', 'pdf-service'] as $group) {
            $consumer = new DatabaseConsumer($this->connection, $options);
            $seenGroups = [];
            $consumer->consume(
                'InvoiceCreated',
                static function (string $message, array $metadata) use (&$seenGroups, $consumer): bool {
                    // No assertion in here: the consumer would record a thrown failure as a failed attempt.
                    $seenGroups[] = $metadata['group'] ?? null;
                    $consumer->stop();
                    return true;
                },
                ['group' => $group]
            );
            $this->assertSame([$group], $seenGroups, "group {$group}");

            $state = $this->stateOf($eventId, $group);
            $this->assertNotNull($state['processed_at'], "group {$group}");
            $this->assertSame(0, (int) $state['attempts'], "group {$group}");
        }

        $rows = (int) $this->pdo->query('SELECT COUNT(*) FROM domain_event_subscriptions')->fetchColumn();
        $this->assertSame(2, $rows);

        // Fan-out leaves the event row itself untouched.
        $this->assertNull($this->stateOf($eventId, null)['processed_at']);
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
    public function testFailedAttemptCountsAttemptsAndNextEventIsProcessed(?string $group, bool $throw): void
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
            function (string $message, array $metadata) use (&$received, $consumer, $throw, $firstId): bool {
                $received[] = (int) $metadata['id'];
                if (count($received) > 10) {
                    $consumer->stop(); // safety net against a regression into an endless loop
                }
                if ((int) $metadata['id'] === $firstId) {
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

        $this->assertSame([$firstId, $secondId], $received);

        $first = $this->stateOf($firstId, $group);
        $this->assertSame(1, (int) $first['attempts']);
        $this->assertSame($throw ? 'order 1 broken' : 'Handler returned false', $first['last_error']);
        $this->assertNull($first['processed_at']);

        $second = $this->stateOf($secondId, $group);
        $this->assertNotNull($second['processed_at']);
        $this->assertNull($second['last_error']);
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
