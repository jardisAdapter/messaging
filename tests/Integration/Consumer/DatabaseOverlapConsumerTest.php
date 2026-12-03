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
 * Deterministic overlap of two consumers in one process (point-to-point).
 *
 * Two events E1, E2. While consumer 1 is inside its handler for E1, the handler starts
 * consumer 2 on a second connection; consumer 2's handler records the event it got and
 * stops. Consumer 1 then stops as well. Each event must have been handled exactly once:
 * consumer 2 must not get E1, which consumer 1 is still working on.
 */
class DatabaseOverlapConsumerTest extends TestCase
{
    private const TOPIC = 'OrderCreated';
    private const SAFETY_ALARM_S = 10;

    private DatabaseConnection $first;
    private DatabaseConnection $second;
    private PDO $pdo;
    private string $events = '';
    private string $subscriptions = '';

    protected function tearDown(): void
    {
        if (isset($this->pdo) && $this->events !== '') {
            $this->pdo->exec("DROP TABLE IF EXISTS {$this->subscriptions}");
            $this->pdo->exec("DROP TABLE IF EXISTS {$this->events}");
        }
        if (isset($this->first)) {
            $this->first->disconnect();
        }
        if (isset($this->second)) {
            $this->second->disconnect();
        }
    }

    /**
     * @return array<string, array{0: string}>
     */
    public static function databases(): array
    {
        return [
            'pgsql' => ['pgsql'],
            'mariadb' => ['mariadb'],
        ];
    }

    #[DataProvider('databases')]
    public function testSecondConsumerDoesNotGetTheEventTheFirstIsHandling(string $database): void
    {
        [$dsn, $user, $password, $schemaFile] = self::connectionFor($database);
        $this->first = new DatabaseConnection($dsn, $user, $password);
        $this->second = new DatabaseConnection($dsn, $user, $password);
        $this->first->connect();
        $this->pdo = $this->first->getClient();

        $this->events = 'ov_' . $database . '_events';
        $this->subscriptions = 'ov_' . $database . '_subscriptions';
        $this->pdo->exec("DROP TABLE IF EXISTS {$this->subscriptions}");
        $this->pdo->exec("DROP TABLE IF EXISTS {$this->events}");
        $schema = file_get_contents($schemaFile);
        $this->assertIsString($schema);
        $this->pdo->exec(str_replace(
            ['domain_event_subscriptions', 'domain_events'],
            [$this->subscriptions, $this->events],
            $schema
        ));

        $options = new DatabaseTransportOptions(
            table: $this->events,
            subscriptionTable: $this->subscriptions,
            pollingIntervalMs: 0,
        );
        $publisher = new DatabasePublisher($this->first, $options);
        $this->assertTrue($publisher->publish(self::TOPIC, '{"order": 1}'));
        $this->assertTrue($publisher->publish(self::TOPIC, '{"order": 2}'));
        $ids = array_map('intval', $this->pdo->query("SELECT id FROM {$this->events} ORDER BY id")
            ->fetchAll(PDO::FETCH_COLUMN));
        $this->assertCount(2, $ids);

        $consumer1 = new DatabaseConsumer($this->first, $options);
        $consumer2 = new DatabaseConsumer($this->second, $options);

        /** @var list<array{0: int, 1: string}> $log */
        $log = [];
        $alarmFired = false;

        // Safety net: if a consumer ever polls without getting an event, the alarm stops both.
        $previousAsync = pcntl_async_signals(true);
        pcntl_signal(SIGALRM, static function () use ($consumer1, $consumer2, &$alarmFired): void {
            $alarmFired = true;
            $consumer1->stop();
            $consumer2->stop();
        });
        pcntl_alarm(self::SAFETY_ALARM_S);

        try {
            $consumer1->consume(
                self::TOPIC,
                static function (string $message, array $metadata) use (&$log, $consumer1, $consumer2): bool {
                    $log[] = [(int) $metadata['id'], 'consumer1'];
                    $consumer2->consume(
                        self::TOPIC,
                        static function (string $message, array $metadata) use (&$log, $consumer2): bool {
                            $log[] = [(int) $metadata['id'], 'consumer2'];
                            $consumer2->stop();
                            return true;
                        }
                    );
                    $consumer1->stop();
                    return true;
                }
            );
        } finally {
            pcntl_alarm(0);
            pcntl_signal(SIGALRM, SIG_DFL);
            pcntl_async_signals($previousAsync);
        }

        $byEvent = [];
        foreach ($log as [$eventId, $consumer]) {
            $byEvent[$eventId][] = $consumer;
        }
        foreach ($byEvent as $eventId => $consumers) {
            $this->assertCount(
                1,
                $consumers,
                sprintf('event %d handled %d times (by %s)', $eventId, count($consumers), implode(', ', $consumers))
            );
        }

        $this->assertFalse($alarmFired, 'safety alarm fired: a consumer polled without getting an event');
        $this->assertSame([$ids[0], 'consumer1'], $log[0] ?? null, 'consumer 1 handles E1 first');
        $this->assertSame([$ids[1], 'consumer2'], $log[1] ?? null, 'consumer 2 handles E2');
        $this->assertCount(2, $log);
    }

    /**
     * @return array{0: string, 1: string, 2: string, 3: string} dsn, user, password, schema file
     */
    private static function connectionFor(string $database): array
    {
        $env = static fn (string $key, string $default): string => $_ENV[$key] ?? (getenv($key) ?: $default);
        $sql = __DIR__ . '/../../../resources/sql/';

        if ($database === 'pgsql') {
            return [
                sprintf(
                    'pgsql:host=%s;port=5432;dbname=%s',
                    $env('POSTGRES_HOST', 'postgres'),
                    $env('POSTGRES_DB', 'messaging')
                ),
                $env('POSTGRES_USER', 'messaging'),
                $env('POSTGRES_PASSWORD', 'messaging'),
                $sql . 'pgsql.sql',
            ];
        }

        return [
            sprintf(
                'mysql:host=%s;port=3306;dbname=%s;charset=utf8mb4',
                $env('MARIADB_HOST', 'mariadb'),
                $env('MARIADB_DATABASE', 'messaging')
            ),
            $env('MARIADB_USER', 'messaging'),
            $env('MARIADB_PASSWORD', 'messaging'),
            $sql . 'mysql.sql',
        ];
    }
}
