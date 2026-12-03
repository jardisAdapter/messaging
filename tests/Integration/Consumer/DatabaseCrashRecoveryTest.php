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
 * A worker killed inside its handler (`handlerInTransaction: true`) holds nothing.
 *
 * Worker 1 writes its protocol row, reports `IN_HANDLER <id>` and sleeps; worker 2 is started and must not
 * get the locked event. After SIGKILL on worker 1 the database ends its transaction, the lock falls and
 * worker 2 handles the event within 10 s. `attempts` is unchanged — a crash is no failed attempt — and the
 * protocol row of the dead worker is gone with its transaction.
 */
class DatabaseCrashRecoveryTest extends TestCase
{
    private const TOPIC = 'OrderCreated';
    private const RECOVERY_LIMIT_S = 10;
    private const TIME_LIMIT_S = 30;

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
    public function testSecondWorkerHandlesTheEventOfAKilledWorker(string $database, ?string $group): void
    {
        $prefix = 'cr_' . ($database === 'pgsql' ? 'pg' : 'maria') . '_' . ($group === null ? 'p2p' : 'fanout');
        $events = "{$prefix}_events";
        $subscriptions = "{$prefix}_subscriptions";
        $log = "{$prefix}_log";

        $config = TransportDatabase::config($database);
        $connection = new DatabaseConnection($config['dsn'], $config['user'], $config['password']);
        $connection->connect();
        $pdo = $this->pdo = $connection->getClient();
        $this->tables = [$log, $subscriptions, $events];
        TransportDatabase::dropTables($pdo, $log);
        TransportDatabase::createTables($pdo, $database, $events, $subscriptions);
        $pdo->exec("CREATE TABLE {$log} (event_id BIGINT NOT NULL, worker VARCHAR(32) NOT NULL)");

        $workerConfig = [
            'dsn' => $config['dsn'],
            'user' => $config['user'],
            'password' => $config['password'],
            'table' => $events,
            'subscriptionTable' => $subscriptions,
            'logTable' => $log,
            'topic' => self::TOPIC,
            'group' => $group,
            'handlerInTransaction' => true,
        ];

        $workers = [];
        try {
            $deadline = microtime(true) + self::TIME_LIMIT_S;
            $workers['w1'] = $first = ConsumeWorkerProcess::start('w1', $workerConfig + ['holdInHandler' => true]);
            $this->assertNotNull($first->awaitLine('READY', $deadline), "w1 not READY\n" . $first->stderr());

            $publisher = new DatabasePublisher(
                $connection,
                new DatabaseTransportOptions(table: $events, subscriptionTable: $subscriptions)
            );
            $this->assertTrue($publisher->publish(self::TOPIC, '{"order": 1}'));
            $eventId = (int) $pdo->query("SELECT id FROM {$events}")->fetchColumn();

            $this->assertSame("IN_HANDLER {$eventId}", $first->awaitLine('IN_HANDLER', $deadline), $first->stderr());

            $workers['w2'] = $second = ConsumeWorkerProcess::start('w2', $workerConfig);
            $this->assertNotNull($second->awaitLine('READY', $deadline), "w2 not READY\n" . $second->stderr());
            usleep(500_000);
            $this->assertSame(1, $this->pending($events, $subscriptions, $group), 'w2 got the event w1 holds');

            $first->signal(SIGKILL);
            $killedAt = microtime(true);
            $this->assertSame(-SIGKILL, $first->awaitExit($deadline));

            while ($this->pending($events, $subscriptions, $group) > 0 && microtime(true) - $killedAt < self::RECOVERY_LIMIT_S) {
                usleep(50_000);
            }
            $recovery = microtime(true) - $killedAt;
            $this->assertSame(
                0,
                $this->pending($events, $subscriptions, $group),
                sprintf("event not handled %.1f s after SIGKILL\n%s", $recovery, $second->stderr())
            );

            $second->signal(SIGTERM);
            $this->assertSame(0, $second->awaitExit($deadline), $second->stderr());

            $attempts = $group === null
                ? $pdo->query("SELECT attempts FROM {$events} WHERE id = {$eventId}")->fetchColumn()
                : $pdo->query("SELECT attempts FROM {$subscriptions} WHERE event_id = {$eventId}")->fetchColumn();
            $this->assertSame(0, (int) $attempts, 'attempts changed by the crash');
            /** @var array<string, int|string> $perWorker */
            $perWorker = $pdo->query("SELECT worker, COUNT(*) FROM {$log} GROUP BY worker")->fetchAll(PDO::FETCH_KEY_PAIR);
            $this->assertSame(['w2' => 1], array_map('intval', $perWorker));
        } finally {
            foreach ($workers as $worker) {
                $worker->close();
            }
        }
    }

    private function pending(string $events, string $subscriptions, ?string $group): int
    {
        $this->assertNotNull($this->pdo);
        $stmt = $this->pdo->prepare($group !== null
            ? "SELECT COUNT(*) FROM {$events} e LEFT JOIN {$subscriptions} s "
                . "ON s.event_id = e.id AND s.consumer_group = :grp WHERE s.processed_at IS NULL"
            : "SELECT COUNT(*) FROM {$events} WHERE processed_at IS NULL");
        $stmt->execute($group !== null ? ['grp' => $group] : []);

        return (int) $stmt->fetchColumn();
    }
}
