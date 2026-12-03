<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Integration\Consumer;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnection;
use JardisAdapter\Messaging\Consumer\DatabaseConsumer;
use JardisAdapter\Messaging\Publisher\DatabasePublisher;
use JardisAdapter\Messaging\Tests\Support\Database\TransportDatabase;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * DatabaseConsumer with default options (session lock, no worker transaction) against a real PostgreSQL and
 * MariaDB, in one process.
 *
 * Every case publishes its events, runs the consumer(s) until a handler stops them and reads the event row
 * (fan-out: the group's subscription row). A safety alarm stops every consumer after 10 s, so a hanging case
 * fails instead of blocking the suite.
 */
class DatabaseSessionLockConsumerTest extends TestCase
{
    private const TOPIC = 'OrderCreated';
    private const SAFETY_ALARM_S = 10;

    private string $events = '';
    private string $subscriptions = '';
    private string $writes = '';
    private ?DatabaseConnection $first = null;
    private ?DatabaseConnection $second = null;
    private ?PDO $pdo = null;
    /** @var list<DatabaseConsumer> */
    private array $consumers = [];
    private bool $alarmFired = false;

    protected function tearDown(): void
    {
        if ($this->pdo !== null) {
            if ($this->pdo->inTransaction()) {
                $this->pdo->rollBack();
            }
            TransportDatabase::dropTables($this->pdo, $this->writes, $this->subscriptions, $this->events);
        }
        $this->first?->disconnect();
        $this->second?->disconnect();
        $this->pdo = null;
        $this->consumers = [];
    }

    /**
     * @return array<string, array{0: string, 1: ?string}>
     */
    public static function cases(): array
    {
        return [
            'pgsql, point-to-point' => ['pgsql', null],
            'pgsql, fan-out' => ['pgsql', 'billing'],
            'mariadb, point-to-point' => ['mariadb', null],
            'mariadb, fan-out' => ['mariadb', 'billing'],
        ];
    }

    /**
     * The handler opens a transaction, writes and returns true without ending it: the consumer rolls it back,
     * counts a failed attempt and goes on with the next event.
     */
    #[DataProvider('cases')]
    public function testTransactionLeftOpenByTheHandlerIsRolledBackAndCounted(string $database, ?string $group): void
    {
        [$e1, $e2] = $this->setUpTables($database, $group, 'open', 2);
        $pdo = $this->pdo;
        $this->assertNotNull($pdo);
        $consumer = $this->consumer($this->first);
        $insert = $pdo->prepare("INSERT INTO {$this->writes} (event_id) VALUES (:id)");
        /** @var list<int> $calls */
        $calls = [];

        $handler = static function (string|array $message, array $metadata) use ($pdo, $insert, $consumer, $e1, &$calls): bool {
            $calls[] = (int) $metadata['id'];
            if ((int) $metadata['id'] === $e1) {
                $pdo->beginTransaction();
                $insert->execute(['id' => $metadata['id']]);
                return true;
            }
            $consumer->stop();
            return true;
        };
        $this->runGuarded(static fn () => $consumer->consume(self::TOPIC, $handler, $group !== null ? ['group' => $group] : []));

        $this->assertSame([$e1, $e2], $calls, 'the next event runs');
        $this->assertFalse($pdo->inTransaction(), 'the open transaction is rolled back');
        $this->assertSame(0, (int) $pdo->query("SELECT COUNT(*) FROM {$this->writes}")->fetchColumn(), 'write gone');
        $row = $this->stateOf($e1, $group);
        $this->assertNull($row['processed_at']);
        $this->assertSame(1, (int) $row['attempts']);
        $this->assertIsString($row['last_error']);
        $this->assertStringContainsString('transaction open', $row['last_error']);
        $this->assertNotNull($this->stateOf($e2, $group)['processed_at'], 'next event marked');
    }

    /**
     * The session lock is released after the event: a failed event of consumer 1 is retried by consumer 2 on
     * another connection while connection 1 is still open.
     */
    #[DataProvider('cases')]
    public function testLockIsReleasedAfterTheEvent(string $database, ?string $group): void
    {
        [$e1] = $this->setUpTables($database, $group, 'rel', 1);
        $consumer1 = $this->consumer($this->first);
        $consumer2 = $this->consumer($this->second);
        $options = $group !== null ? ['group' => $group] : [];
        /** @var list<array{0: int, 1: string}> $calls */
        $calls = [];

        $this->runGuarded(function () use ($consumer1, $consumer2, $options, &$calls): void {
            $consumer1->consume(self::TOPIC, static function (string|array $m, array $meta) use ($consumer1, &$calls): bool {
                $calls[] = [(int) $meta['id'], 'consumer1'];
                $consumer1->stop();
                return false;
            }, $options);
            $consumer2->consume(self::TOPIC, static function (string|array $m, array $meta) use ($consumer2, &$calls): bool {
                $calls[] = [(int) $meta['id'], 'consumer2'];
                $consumer2->stop();
                return true;
            }, $options);
        });

        $this->assertFalse($this->alarmFired, 'safety alarm fired: consumer 2 never got the failed event');
        $this->assertSame([[$e1, 'consumer1'], [$e1, 'consumer2']], $calls);
        $row = $this->stateOf($e1, $group);
        $this->assertNotNull($row['processed_at']);
    }

    /**
     * Rot-Beweis Freigabe: inside an open caller transaction the booking is invisible to other sessions, so the
     * lock is kept — consumer 2 must not get the event. After commit() it is marked processed.
     */
    #[DataProvider('cases')]
    public function testOpenCallerTransactionKeepsTheLock(string $database, ?string $group): void
    {
        [$e1, $e2] = $this->setUpTables($database, $group, 'ftx', 2);
        $this->assertNotNull($this->first);
        $this->assertNotNull($this->second);
        $pdo1 = $this->first->getClient();
        $this->second->getClient()->exec($database === 'pgsql'
            ? "SET lock_timeout = '1s'"
            : 'SET SESSION innodb_lock_wait_timeout = 1');
        $consumer1 = $this->consumer($this->first);
        $consumer2 = $this->consumer($this->second);
        $options = $group !== null ? ['group' => $group] : [];
        /** @var list<array{0: int, 1: string}> $calls */
        $calls = [];

        $pdo1->beginTransaction();
        $this->runGuarded(function () use ($consumer1, $consumer2, $options, &$calls): void {
            $consumer1->consume(self::TOPIC, static function (string|array $m, array $meta) use ($consumer1, &$calls): bool {
                $calls[] = [(int) $meta['id'], 'consumer1'];
                $consumer1->stop();
                return true;
            }, $options);
            $consumer2->consume(self::TOPIC, static function (string|array $m, array $meta) use ($consumer2, &$calls): bool {
                $calls[] = [(int) $meta['id'], 'consumer2'];
                $consumer2->stop();
                return true;
            }, $options);
        });
        $this->assertTrue($pdo1->inTransaction(), 'the consumer leaves the caller transaction open');
        $pdo1->commit();

        $this->assertSame([[$e1, 'consumer1'], [$e2, 'consumer2']], $calls, 'consumer 2 got the event consumer 1 holds');
        $this->assertNotNull($this->stateOf($e1, $group)['processed_at'], 'event 1 marked after commit');
        $this->assertNotNull($this->stateOf($e2, $group)['processed_at'], 'event 2 marked');
    }

    /**
     * @return list<int> ids of the published events
     */
    private function setUpTables(string $database, ?string $group, string $case, int $count): array
    {
        $prefix = 'sl_' . $case . '_' . ($database === 'pgsql' ? 'pg' : 'maria') . '_' . ($group === null ? 'p2p' : 'fo');
        $this->events = "{$prefix}_events";
        $this->subscriptions = "{$prefix}_subscriptions";
        $this->writes = "{$prefix}_writes";

        $config = TransportDatabase::config($database);
        $this->first = new DatabaseConnection($config['dsn'], $config['user'], $config['password']);
        $this->second = new DatabaseConnection($config['dsn'], $config['user'], $config['password']);
        $this->first->connect();
        $this->second->connect();
        $pdo = $this->pdo = $this->first->getClient();
        TransportDatabase::dropTables($pdo, $this->writes);
        TransportDatabase::createTables($pdo, $database, $this->events, $this->subscriptions);
        $pdo->exec("CREATE TABLE {$this->writes} (event_id BIGINT NOT NULL)");

        $publisher = new DatabasePublisher($this->first, $this->options());
        for ($i = 1; $i <= $count; $i++) {
            $this->assertTrue($publisher->publish(self::TOPIC, json_encode(['order' => $i], JSON_THROW_ON_ERROR)));
        }

        return array_map('intval', $pdo->query("SELECT id FROM {$this->events} ORDER BY id")->fetchAll(PDO::FETCH_COLUMN));
    }

    private function options(): DatabaseTransportOptions
    {
        return new DatabaseTransportOptions(
            table: $this->events,
            subscriptionTable: $this->subscriptions,
            pollingIntervalMs: 0,
        );
    }

    private function consumer(?DatabaseConnection $connection): DatabaseConsumer
    {
        $this->assertNotNull($connection);

        return $this->consumers[] = new DatabaseConsumer($connection, $this->options());
    }

    private function runGuarded(callable $run): void
    {
        $this->alarmFired = false;
        $previousAsync = pcntl_async_signals(true);
        pcntl_signal(SIGALRM, function (): void {
            $this->alarmFired = true;
            foreach ($this->consumers as $consumer) {
                $consumer->stop();
            }
        });
        pcntl_alarm(self::SAFETY_ALARM_S);
        try {
            $run();
        } finally {
            pcntl_alarm(0);
            pcntl_signal(SIGALRM, SIG_DFL);
            pcntl_async_signals($previousAsync);
        }
    }

    /**
     * @return array{processed_at: mixed, attempts: mixed, last_error: mixed}
     */
    private function stateOf(int $eventId, ?string $group): array
    {
        $this->assertNotNull($this->pdo);
        $rows = $group === null
            ? $this->pdo->query("SELECT processed_at, attempts, last_error FROM {$this->events} WHERE id = {$eventId}")
                ->fetchAll(PDO::FETCH_ASSOC)
            : $this->pdo->query(
                "SELECT processed_at, attempts, last_error FROM {$this->subscriptions} WHERE event_id = {$eventId}"
            )->fetchAll(PDO::FETCH_ASSOC);
        $this->assertCount(1, $rows, "state rows of event {$eventId}");

        /** @var array{processed_at: mixed, attempts: mixed, last_error: mixed} */
        return $rows[0];
    }
}
