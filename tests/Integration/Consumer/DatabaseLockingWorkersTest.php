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
 * Consumer processes with `handlerInTransaction: true` against a real PostgreSQL or MariaDB.
 *
 * Same form as DatabaseConcurrentConsumersTest (workers report READY, then N events are published, the test
 * waits until none is pending, stops the workers with SIGTERM and reads the protocol table the handlers wrote),
 * with the option switched on in consume-worker.php: per group every event is handled exactly once.
 */
class DatabaseLockingWorkersTest extends TestCase
{
    private const N = 200;
    private const TOPIC = 'OrderCreated';
    private const TIME_LIMIT_S = 60;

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
     * @return array<string, array{0: string, 1: array<string, ?string>, 2: bool}>
     *         database, worker name => group (null = point-to-point), deleteAfterProcessing
     */
    public static function cases(): array
    {
        $cases = [];
        foreach (['pgsql', 'mariadb'] as $db) {
            $cases["{$db}, point-to-point"] = [$db, ['w1' => null, 'w2' => null], false];
            $cases["{$db}, fan-out same group"] = [$db, ['w1' => 'billing', 'w2' => 'billing'], false];
            $cases["{$db}, groups A and B in parallel"] = [$db, ['a1' => 'A', 'a2' => 'A', 'b1' => 'B', 'b2' => 'B'], false];
            $cases["{$db}, point-to-point, deleteAfterProcessing"] = [$db, ['w1' => null, 'w2' => null], true];
        }

        return $cases;
    }

    /**
     * @param array<string, ?string> $workerGroups
     */
    #[DataProvider('cases')]
    public function testEveryEventIsHandledExactlyOncePerGroup(
        string $database,
        array $workerGroups,
        bool $deleteAfterProcessing,
    ): void {
        $groups = array_values(array_unique(array_map(static fn (?string $g): string => $g ?? '', $workerGroups)));
        $prefix = 'lw_' . ($database === 'pgsql' ? 'pg' : 'maria') . '_' . count($workerGroups) . '_'
            . ($groups === [''] ? 'p2p' : 'fanout') . ($deleteAfterProcessing ? '_del' : '');
        $events = "{$prefix}_events";
        $subscriptions = "{$prefix}_subscriptions";
        $log = "{$prefix}_log";

        $config = TransportDatabase::config($database);
        $connection = new DatabaseConnection($config['dsn'], $config['user'], $config['password']);
        $connection->connect();
        $this->pdo = $connection->getClient();
        $this->tables = [$log, $subscriptions, $events];
        TransportDatabase::dropTables($this->pdo, $log);
        TransportDatabase::createTables($this->pdo, $database, $events, $subscriptions);
        $this->pdo->exec("CREATE TABLE {$log} (event_id BIGINT NOT NULL, worker VARCHAR(32) NOT NULL)");

        /** @var array<string, ConsumeWorkerProcess> $workers */
        $workers = [];
        try {
            foreach ($workerGroups as $name => $group) {
                $workers[$name] = ConsumeWorkerProcess::start($name, [
                    'dsn' => $config['dsn'],
                    'user' => $config['user'],
                    'password' => $config['password'],
                    'table' => $events,
                    'subscriptionTable' => $subscriptions,
                    'logTable' => $log,
                    'topic' => self::TOPIC,
                    'group' => $group,
                    'handlerInTransaction' => true,
                    'deleteAfterProcessing' => $deleteAfterProcessing,
                ]);
            }
            $deadline = microtime(true) + self::TIME_LIMIT_S;
            foreach ($workers as $name => $worker) {
                if ($worker->awaitLine('READY', $deadline) === null) {
                    $this->fail("worker {$name} did not report READY\n" . $this->stderrOf($workers));
                }
            }

            $publisher = new DatabasePublisher(
                $connection,
                new DatabaseTransportOptions(table: $events, subscriptionTable: $subscriptions)
            );
            for ($i = 1; $i <= self::N; $i++) {
                $this->assertTrue($publisher->publish(self::TOPIC, json_encode(['order' => $i], JSON_THROW_ON_ERROR)));
            }

            foreach ($groups as $group) {
                $this->awaitNothingPending($events, $subscriptions, $group, $deadline, $workers);
            }

            foreach ($workers as $worker) {
                $worker->signal(SIGTERM);
            }
            $exitCodes = [];
            foreach ($workers as $name => $worker) {
                $exitCodes[$name] = $worker->awaitExit($deadline);
            }

            /** @var array<string, int|string> $perWorker */
            $perWorker = $this->pdo->query("SELECT worker, COUNT(*) FROM {$log} GROUP BY worker")
                ->fetchAll(PDO::FETCH_KEY_PAIR);
            $context = sprintf(
                "per worker=%s, exit=%s\n%s",
                json_encode($perWorker),
                json_encode($exitCodes),
                $this->stderrOf($workers)
            );

            foreach ($groups as $group) {
                $names = array_keys(array_filter($workerGroups, static fn (?string $g): bool => ($g ?? '') === $group));
                $in = "'" . implode("', '", $names) . "'";
                $rows = (int) $this->pdo->query("SELECT COUNT(*) FROM {$log} WHERE worker IN ({$in})")->fetchColumn();
                $distinct = (int) $this->pdo->query("SELECT COUNT(DISTINCT event_id) FROM {$log} WHERE worker IN ({$in})")
                    ->fetchColumn();
                $label = $group === '' ? 'point-to-point' : "group {$group}";
                $this->assertSame(
                    self::N,
                    $rows,
                    sprintf('%s: log rows %d %s N = %d — %s', $label, $rows, $rows > self::N ? '>' : '<', self::N, $context)
                );
                $this->assertSame(self::N, $distinct, "{$label}: distinct event_id != N — {$context}");
            }
            if (count($workerGroups) === 2) {
                foreach (array_keys($workerGroups) as $name) {
                    $this->assertGreaterThan(0, (int) ($perWorker[$name] ?? 0), "worker {$name} handled nothing — {$context}");
                }
            }
            foreach ($exitCodes as $name => $code) {
                $this->assertSame(0, $code, "worker {$name} exit code — {$context}");
            }
            $this->assertStringNotContainsString('1213', $this->stderrOf($workers), 'deadlock in a worker');
            if ($deleteAfterProcessing) {
                $this->assertSame(0, (int) $this->pdo->query("SELECT COUNT(*) FROM {$events}")->fetchColumn());
            }
        } finally {
            foreach ($workers as $worker) {
                $worker->close();
            }
        }
    }

    /**
     * @param array<string, ConsumeWorkerProcess> $workers
     */
    private function awaitNothingPending(
        string $events,
        string $subscriptions,
        string $group,
        float $deadline,
        array $workers
    ): void {
        $pdo = $this->pdo;
        $this->assertNotNull($pdo);
        $stmt = $pdo->prepare($group !== ''
            ? "SELECT COUNT(*) FROM {$events} e LEFT JOIN {$subscriptions} s "
                . "ON s.event_id = e.id AND s.consumer_group = :grp "
                . "WHERE s.processed_at IS NULL AND COALESCE(s.attempts, 0) < :max_attempts"
            : "SELECT COUNT(*) FROM {$events} WHERE processed_at IS NULL AND attempts < :max_attempts");
        $params = ['max_attempts' => (new DatabaseTransportOptions())->maxAttempts];
        if ($group !== '') {
            $params['grp'] = $group;
        }

        while (microtime(true) < $deadline) {
            $stmt->execute($params);
            $pending = (int) $stmt->fetchColumn();
            $stmt->closeCursor();
            if ($pending === 0) {
                return;
            }
            foreach ($workers as $name => $worker) {
                if (!$worker->isRunning()) {
                    $this->fail("worker {$name} ended early, {$pending} events pending\n" . $this->stderrOf($workers));
                }
            }
            usleep(50_000);
        }

        $this->fail('events still pending after ' . self::TIME_LIMIT_S . " s\n" . $this->stderrOf($workers));
    }

    /**
     * @param array<string, ConsumeWorkerProcess> $workers
     */
    private function stderrOf(array $workers): string
    {
        return implode('', array_map(static fn (ConsumeWorkerProcess $w): string => $w->stderr(), $workers));
    }
}
