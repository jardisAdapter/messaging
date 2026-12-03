<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Integration\Consumer;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnection;
use JardisAdapter\Messaging\Publisher\DatabasePublisher;
use JardisAdapter\Messaging\Tests\Support\Database\ConsumeWorkerProcess;
use JardisAdapter\Messaging\Tests\Support\Database\TransportDatabase;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Consumer processes with default options (session lock, no worker transaction) against a real PostgreSQL or
 * MariaDB.
 *
 * (1) Two workers whose handler writes its protocol row in its own transaction: every event is handled exactly
 *     once. (2) A worker killed inside its handler holds nothing: the session lock falls with the connection and
 *     a second worker handles the event within 10 s. The protocol row of the dead worker stays (it was written
 *     in autocommit — the at-least-once gap), so (2) checks that the event ends up marked once.
 */
class DatabaseSessionLockWorkersTest extends TestCase
{
    private const N = 200;
    private const TOPIC = 'OrderCreated';
    private const TIME_LIMIT_S = 60;
    private const RECOVERY_LIMIT_S = 10;

    private ?PDO $pdo = null;
    /** @var list<string> */
    private array $tables = [];

    protected function tearDown(): void
    {
        if ($this->pdo !== null) {
            TransportDatabase::dropTables($this->pdo, ...$this->tables);
        }
        $this->pdo = null;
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

    #[DataProvider('cases')]
    public function testTwoWorkersWithHandlerTransactionsHandleEveryEventOnce(string $database, ?string $group): void
    {
        [$connection, $workerConfig] = $this->setUpTables($database, $group, 'two');
        $workers = [];
        try {
            $deadline = microtime(true) + self::TIME_LIMIT_S;
            foreach (['w1', 'w2'] as $name) {
                $workers[$name] = ConsumeWorkerProcess::start($name, $workerConfig + ['handlerOwnTransaction' => true]);
            }
            foreach ($workers as $name => $worker) {
                $this->assertNotNull($worker->awaitLine('READY', $deadline), "{$name} not READY\n" . $this->stderrOf($workers));
            }

            $publisher = $this->publisher($connection, $workerConfig);
            for ($i = 1; $i <= self::N; $i++) {
                $this->assertTrue($publisher->publish(self::TOPIC, json_encode(['order' => $i], JSON_THROW_ON_ERROR)));
            }

            while ($this->pending($workerConfig, $group) > 0 && microtime(true) < $deadline) {
                foreach ($workers as $name => $worker) {
                    $this->assertTrue($worker->isRunning(), "{$name} ended early\n" . $this->stderrOf($workers));
                }
                usleep(50_000);
            }
            foreach ($workers as $worker) {
                $worker->signal(SIGTERM);
            }
            $exitCodes = [];
            foreach ($workers as $name => $worker) {
                $exitCodes[$name] = $worker->awaitExit($deadline);
            }

            $log = $workerConfig['logTable'];
            $this->assertNotNull($this->pdo);
            /** @var array<string, int|string> $perWorker */
            $perWorker = $this->pdo->query("SELECT worker, COUNT(*) FROM {$log} GROUP BY worker")->fetchAll(PDO::FETCH_KEY_PAIR);
            $context = sprintf("per worker=%s, exit=%s\n%s", json_encode($perWorker), json_encode($exitCodes), $this->stderrOf($workers));
            $rows = (int) $this->pdo->query("SELECT COUNT(*) FROM {$log}")->fetchColumn();
            $distinct = (int) $this->pdo->query("SELECT COUNT(DISTINCT event_id) FROM {$log}")->fetchColumn();

            $this->assertSame(0, $this->pending($workerConfig, $group), "events still pending — {$context}");
            $this->assertSame(self::N, $rows, "log rows {$rows} != N — {$context}");
            $this->assertSame(self::N, $distinct, "distinct event_id != N — {$context}");
            $this->assertSame(['w1' => 0, 'w2' => 0], $exitCodes, $context);
        } finally {
            foreach ($workers as $worker) {
                $worker->close();
            }
        }
    }

    #[DataProvider('cases')]
    public function testSecondWorkerHandlesTheEventOfAKilledWorker(string $database, ?string $group): void
    {
        [$connection, $workerConfig] = $this->setUpTables($database, $group, 'kill');
        $this->assertNotNull($this->pdo);
        $workers = [];
        try {
            $deadline = microtime(true) + self::TIME_LIMIT_S;
            $workers['w1'] = $first = ConsumeWorkerProcess::start('w1', $workerConfig + ['holdInHandler' => true]);
            $this->assertNotNull($first->awaitLine('READY', $deadline), "w1 not READY\n" . $first->stderr());

            $this->assertTrue($this->publisher($connection, $workerConfig)->publish(self::TOPIC, '{"order": 1}'));
            $eventId = (int) $this->pdo->query("SELECT id FROM {$workerConfig['table']}")->fetchColumn();
            $this->assertSame("IN_HANDLER {$eventId}", $first->awaitLine('IN_HANDLER', $deadline), $first->stderr());

            $workers['w2'] = $second = ConsumeWorkerProcess::start('w2', $workerConfig);
            $this->assertNotNull($second->awaitLine('READY', $deadline), "w2 not READY\n" . $second->stderr());
            usleep(500_000);
            $this->assertSame(1, $this->pending($workerConfig, $group), 'w2 got the event w1 holds');
            $this->assertSame(0, $this->logRowsOf('w2', $workerConfig['logTable']), 'w2 ran the handler for the held event');

            $first->signal(SIGKILL);
            $killedAt = microtime(true);
            $this->assertSame(-SIGKILL, $first->awaitExit($deadline));
            while ($this->pending($workerConfig, $group) > 0 && microtime(true) - $killedAt < self::RECOVERY_LIMIT_S) {
                usleep(50_000);
            }
            $recovery = microtime(true) - $killedAt;
            $this->assertSame(
                0,
                $this->pending($workerConfig, $group),
                sprintf("event not handled %.1f s after SIGKILL\n%s", $recovery, $second->stderr())
            );

            $second->signal(SIGTERM);
            $this->assertSame(0, $second->awaitExit($deadline), $second->stderr());

            $table = $group === null ? $workerConfig['table'] : $workerConfig['subscriptionTable'];
            $column = $group === null ? 'id' : 'event_id';
            $state = $this->pdo->query("SELECT processed_at, attempts FROM {$table} WHERE {$column} = {$eventId}")
                ->fetchAll(PDO::FETCH_ASSOC);
            $this->assertCount(1, $state, 'event marked once');
            $this->assertNotNull($state[0]['processed_at']);
            $this->assertSame(0, (int) $state[0]['attempts'], 'attempts changed by the crash');
            $this->assertSame(1, $this->logRowsOf('w2', $workerConfig['logTable']), 'w2 handled the event once');
        } finally {
            foreach ($workers as $worker) {
                $worker->close();
            }
        }
    }

    /**
     * @return array{0: DatabaseConnection, 1: array{dsn: string, user: string, password: string, table: string,
     *         subscriptionTable: string, logTable: string, topic: string, group: ?string}}
     */
    private function setUpTables(string $database, ?string $group, string $case): array
    {
        $prefix = 'slw_' . $case . '_' . ($database === 'pgsql' ? 'pg' : 'maria') . '_' . ($group === null ? 'p2p' : 'fo');
        $config = TransportDatabase::config($database);
        $connection = new DatabaseConnection($config['dsn'], $config['user'], $config['password']);
        $connection->connect();
        $pdo = $this->pdo = $connection->getClient();
        $this->tables = ["{$prefix}_log", "{$prefix}_subscriptions", "{$prefix}_events"];
        TransportDatabase::dropTables($pdo, "{$prefix}_log");
        TransportDatabase::createTables($pdo, $database, "{$prefix}_events", "{$prefix}_subscriptions");
        $pdo->exec("CREATE TABLE {$prefix}_log (event_id BIGINT NOT NULL, worker VARCHAR(32) NOT NULL)");

        return [$connection, [
            'dsn' => $config['dsn'],
            'user' => $config['user'],
            'password' => $config['password'],
            'table' => "{$prefix}_events",
            'subscriptionTable' => "{$prefix}_subscriptions",
            'logTable' => "{$prefix}_log",
            'topic' => self::TOPIC,
            'group' => $group,
        ]];
    }

    /**
     * @param array{table: string, subscriptionTable: string} $workerConfig
     */
    private function publisher(DatabaseConnection $connection, array $workerConfig): DatabasePublisher
    {
        return new DatabasePublisher(
            $connection,
            new DatabaseTransportOptions(table: $workerConfig['table'], subscriptionTable: $workerConfig['subscriptionTable'])
        );
    }

    /**
     * @param array{table: string, subscriptionTable: string} $workerConfig
     */
    private function pending(array $workerConfig, ?string $group): int
    {
        $this->assertNotNull($this->pdo);
        $stmt = $this->pdo->prepare($group !== null
            ? "SELECT COUNT(*) FROM {$workerConfig['table']} e LEFT JOIN {$workerConfig['subscriptionTable']} s "
                . "ON s.event_id = e.id AND s.consumer_group = :grp WHERE s.processed_at IS NULL"
            : "SELECT COUNT(*) FROM {$workerConfig['table']} WHERE processed_at IS NULL");
        $stmt->execute($group !== null ? ['grp' => $group] : []);

        return (int) $stmt->fetchColumn();
    }

    private function logRowsOf(string $worker, string $log): int
    {
        $this->assertNotNull($this->pdo);
        $stmt = $this->pdo->prepare("SELECT COUNT(*) FROM {$log} WHERE worker = :worker");
        $stmt->execute(['worker' => $worker]);

        return (int) $stmt->fetchColumn();
    }

    /**
     * @param array<string, ConsumeWorkerProcess> $workers
     */
    private function stderrOf(array $workers): string
    {
        return implode('', array_map(static fn (ConsumeWorkerProcess $w): string => $w->stderr(), $workers));
    }
}
