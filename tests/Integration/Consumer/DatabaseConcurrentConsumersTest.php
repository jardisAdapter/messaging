<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Integration\Consumer;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnection;
use JardisAdapter\Messaging\Publisher\DatabasePublisher;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;

/**
 * Two consumer processes on the same topic must handle each of N events exactly once.
 *
 * Each case starts two workers (tests/Support/Database/consume-worker.php) against a real
 * PostgreSQL or MariaDB, waits for both to report READY, publishes N events, waits until
 * none is pending, stops both workers with SIGTERM and then reads the protocol table the
 * handlers wrote (event_id, worker). Every case uses its own tables.
 */
class DatabaseConcurrentConsumersTest extends TestCase
{
    private const N = 200;
    private const TOPIC = 'OrderCreated';
    private const GROUP = 'billing';
    private const TIME_LIMIT_S = 60;
    private const WORKER = __DIR__ . '/../../Support/Database/consume-worker.php';

    private ?PDO $pdo = null;
    /** @var list<string> */
    private array $tables = [];

    protected function tearDown(): void
    {
        if ($this->pdo !== null) {
            foreach ($this->tables as $table) {
                $this->pdo->exec("DROP TABLE IF EXISTS {$table}");
            }
        }
        $this->pdo = null;
    }

    /**
     * @return array<string, array{0: string, 1: bool}>
     */
    public static function cases(): array
    {
        return [
            'pgsql, point-to-point' => ['pgsql', false],
            'pgsql, fan-out same group' => ['pgsql', true],
            'mariadb, point-to-point' => ['mariadb', false],
            'mariadb, fan-out same group' => ['mariadb', true],
        ];
    }

    #[DataProvider('cases')]
    public function testTwoWorkersProcessEveryEventExactlyOnce(string $database, bool $fanOut): void
    {
        $prefix = 'cc_' . ($database === 'pgsql' ? 'pg' : 'maria') . '_' . ($fanOut ? 'fanout' : 'p2p');
        $events = "{$prefix}_events";
        $subscriptions = "{$prefix}_subscriptions";
        $log = "{$prefix}_log";

        [$dsn, $user, $password, $schemaFile] = self::connectionFor($database);
        $connection = new DatabaseConnection($dsn, $user, $password);
        $connection->connect();
        $this->pdo = $connection->getClient();
        $this->tables = [$log, $subscriptions, $events];
        foreach ($this->tables as $table) {
            $this->pdo->exec("DROP TABLE IF EXISTS {$table}");
        }

        $schema = file_get_contents($schemaFile);
        $this->assertIsString($schema);
        $this->pdo->exec(str_replace(
            ['domain_event_subscriptions', 'domain_events'],
            [$subscriptions, $events],
            $schema
        ));
        $this->pdo->exec("CREATE TABLE {$log} (event_id BIGINT NOT NULL, worker VARCHAR(32) NOT NULL)");

        $workers = [];
        try {
            foreach (['w1', 'w2'] as $name) {
                $workers[$name] = $this->startWorker([
                    'dsn' => $dsn,
                    'user' => $user,
                    'password' => $password,
                    'table' => $events,
                    'subscriptionTable' => $subscriptions,
                    'logTable' => $log,
                    'topic' => self::TOPIC,
                    'worker' => $name,
                    'group' => $fanOut ? self::GROUP : null,
                ]);
            }
            $deadline = microtime(true) + self::TIME_LIMIT_S;
            foreach ($workers as $name => $worker) {
                $this->awaitReady($name, $worker, $deadline);
            }

            $publisher = new DatabasePublisher(
                $connection,
                new DatabaseTransportOptions(table: $events, subscriptionTable: $subscriptions)
            );
            for ($i = 1; $i <= self::N; $i++) {
                $this->assertTrue($publisher->publish(self::TOPIC, json_encode(['order' => $i], JSON_THROW_ON_ERROR)));
            }

            $this->awaitNothingPending($events, $subscriptions, $fanOut, $deadline, $workers);

            foreach ($workers as $worker) {
                proc_terminate($worker['process'], SIGTERM);
            }
            $exitCodes = [];
            foreach ($workers as $name => $worker) {
                $exitCodes[$name] = $this->awaitExit($worker, $deadline);
            }

            $rows = (int) $this->pdo->query("SELECT COUNT(*) FROM {$log}")->fetchColumn();
            $distinct = (int) $this->pdo->query("SELECT COUNT(DISTINCT event_id) FROM {$log}")->fetchColumn();
            /** @var array<string, int|string> $perWorker */
            $perWorker = $this->pdo->query("SELECT worker, COUNT(*) FROM {$log} GROUP BY worker")
                ->fetchAll(PDO::FETCH_KEY_PAIR);
            $context = sprintf(
                "rows=%d, distinct event_id=%d, per worker=%s, exit=%s\n%s",
                $rows,
                $distinct,
                json_encode($perWorker),
                json_encode($exitCodes),
                $this->stderrOf($workers)
            );

            $this->assertSame(
                self::N,
                $rows,
                sprintf('log rows %d %s N = %d — %s', $rows, $rows > self::N ? '>' : '<', self::N, $context)
            );
            $this->assertSame(self::N, $distinct, "distinct event_id != N — {$context}");
            foreach (['w1', 'w2'] as $name) {
                $this->assertGreaterThan(0, (int) ($perWorker[$name] ?? 0), "worker {$name} handled nothing — {$context}");
            }
            foreach ($exitCodes as $name => $code) {
                $this->assertSame(0, $code, "worker {$name} exit code — {$context}");
            }
        } finally {
            foreach ($workers as $worker) {
                $status = proc_get_status($worker['process']);
                if ($status['running']) {
                    proc_terminate($worker['process'], SIGKILL);
                }
                foreach ($worker['pipes'] as $pipe) {
                    if (is_resource($pipe)) {
                        fclose($pipe);
                    }
                }
                proc_close($worker['process']);
                if (is_file($worker['stderrFile'])) {
                    unlink($worker['stderrFile']);
                }
            }
        }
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

    /**
     * @param array<string, mixed> $config
     * @return array{process: resource, pipes: array<int, resource>, stderrFile: string}
     */
    private function startWorker(array $config): array
    {
        $stderrFile = tempnam(sys_get_temp_dir(), 'consume-worker-');
        $this->assertIsString($stderrFile);

        // Compose sets XDEBUG_MODE=debug, which overrides xdebug.mode — switch both off for the workers.
        $env = getenv();
        $env['XDEBUG_MODE'] = 'off';

        $process = proc_open(
            [PHP_BINARY, '-d', 'xdebug.mode=off', self::WORKER, json_encode($config, JSON_THROW_ON_ERROR)],
            [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['file', $stderrFile, 'w']],
            $pipes,
            null,
            $env
        );
        if (!is_resource($process)) {
            throw new RuntimeException('proc_open failed for consume-worker.php');
        }

        return ['process' => $process, 'pipes' => $pipes, 'stderrFile' => $stderrFile];
    }

    /**
     * @param array{process: resource, pipes: array<int, resource>, stderrFile: string} $worker
     */
    private function awaitReady(string $name, array $worker, float $deadline): void
    {
        $stdout = $worker['pipes'][1];
        while (microtime(true) < $deadline) {
            $read = [$stdout];
            $write = $except = null;
            if (stream_select($read, $write, $except, 0, 200_000) === 1) {
                $line = fgets($stdout);
                if ($line === false) {
                    break; // EOF: the worker died before READY
                }
                if (trim($line) === 'READY') {
                    return;
                }
            }
        }

        $this->fail("worker {$name} did not report READY\n" . $this->stderrOf([$name => $worker]));
    }

    /**
     * @param array<string, array{process: resource, pipes: array<int, resource>, stderrFile: string}> $workers
     */
    private function awaitNothingPending(
        string $events,
        string $subscriptions,
        bool $fanOut,
        float $deadline,
        array $workers
    ): void {
        // Same pending condition as the consumer's fetch; the worker runs with the default maxAttempts.
        $pdo = $this->pdo;
        $this->assertNotNull($pdo);
        $stmt = $pdo->prepare($fanOut
            ? "SELECT COUNT(*) FROM {$events} e LEFT JOIN {$subscriptions} s "
                . "ON s.event_id = e.id AND s.consumer_group = :grp "
                . "WHERE s.processed_at IS NULL AND COALESCE(s.attempts, 0) < :max_attempts"
            : "SELECT COUNT(*) FROM {$events} WHERE processed_at IS NULL AND attempts < :max_attempts");
        $params = ['max_attempts' => (new DatabaseTransportOptions())->maxAttempts];
        if ($fanOut) {
            $params['grp'] = self::GROUP;
        }

        while (microtime(true) < $deadline) {
            $stmt->execute($params);
            $pending = (int) $stmt->fetchColumn();
            $stmt->closeCursor();
            if ($pending === 0) {
                return;
            }
            foreach ($workers as $name => $worker) {
                if (!proc_get_status($worker['process'])['running']) {
                    $this->fail("worker {$name} ended early, {$pending} events pending\n" . $this->stderrOf($workers));
                }
            }
            usleep(50_000);
        }

        $this->fail('events still pending after ' . self::TIME_LIMIT_S . " s\n" . $this->stderrOf($workers));
    }

    /**
     * @param array{process: resource, pipes: array<int, resource>, stderrFile: string} $worker
     */
    private function awaitExit(array $worker, float $deadline): int
    {
        while (microtime(true) < $deadline) {
            $status = proc_get_status($worker['process']);
            if (!$status['running']) {
                return $status['signaled'] ? -$status['termsig'] : $status['exitcode'];
            }
            usleep(20_000);
        }

        return PHP_INT_MIN; // still running at the time limit; finally kills it
    }

    /**
     * @param array<string, array{process: resource, pipes: array<int, resource>, stderrFile: string}> $workers
     */
    private function stderrOf(array $workers): string
    {
        $out = '';
        foreach ($workers as $name => $worker) {
            $err = is_file($worker['stderrFile']) ? trim((string) file_get_contents($worker['stderrFile'])) : '';
            $out .= "[stderr {$name}] " . ($err === '' ? '(empty)' : $err) . "\n";
        }

        return $out;
    }
}
