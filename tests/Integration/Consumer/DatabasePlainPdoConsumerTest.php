<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Integration\Consumer;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Consumer\DatabaseConsumer;
use JardisAdapter\Messaging\Factory\ConnectionFactory;
use JardisAdapter\Messaging\Publisher\DatabasePublisher;
use JardisAdapter\Messaging\Tests\Support\Database\TransportDatabase;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * DatabaseConsumer with default options over a plain `new PDO`, hooked in via ConnectionFactory::fromPdo().
 *
 * The handler runs its own `beginTransaction()` … `commit()`: it succeeds, the event is marked processed once,
 * the handler's write stays. No Jardis class outside this package is involved.
 */
class DatabasePlainPdoConsumerTest extends TestCase
{
    private const TOPIC = 'OrderCreated';
    private const SAFETY_ALARM_S = 10;

    private ?PDO $pdo = null;
    /** @var list<string> */
    private array $tables = [];

    protected function tearDown(): void
    {
        if ($this->pdo !== null) {
            if ($this->pdo->inTransaction()) {
                $this->pdo->rollBack();
            }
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
    public function testHandlerWithItsOwnTransactionSucceeds(string $database, ?string $group): void
    {
        $prefix = 'pp_' . ($database === 'pgsql' ? 'pg' : 'maria') . '_' . ($group === null ? 'p2p' : 'fanout');
        $events = "{$prefix}_events";
        $subscriptions = "{$prefix}_subscriptions";
        $writes = "{$prefix}_writes";

        $config = TransportDatabase::config($database);
        $pdo = $this->pdo = new PDO($config['dsn'], $config['user'], $config['password']);
        $this->tables = [$writes, $subscriptions, $events];
        TransportDatabase::dropTables($pdo, $writes);
        TransportDatabase::createTables($pdo, $database, $events, $subscriptions);
        $pdo->exec("CREATE TABLE {$writes} (event_id BIGINT NOT NULL)");

        $connection = (new ConnectionFactory())->fromPdo($pdo);
        $options = new DatabaseTransportOptions(table: $events, subscriptionTable: $subscriptions, pollingIntervalMs: 0);
        $this->assertTrue((new DatabasePublisher($connection, $options))->publish(self::TOPIC, '{"order": 1}'));
        $eventId = (int) $pdo->query("SELECT id FROM {$events}")->fetchColumn();

        $consumer = new DatabaseConsumer($connection, $options);
        $calls = 0;
        $insert = $pdo->prepare("INSERT INTO {$writes} (event_id) VALUES (:id)");

        $previousAsync = pcntl_async_signals(true);
        pcntl_signal(SIGALRM, static fn () => $consumer->stop());
        pcntl_alarm(self::SAFETY_ALARM_S);
        try {
            $consumer->consume(
                self::TOPIC,
                static function (string|array $message, array $metadata) use ($pdo, $insert, $consumer, &$calls): bool {
                    $calls++;
                    $pdo->beginTransaction();
                    $insert->execute(['id' => $metadata['id']]);
                    $pdo->commit();
                    $consumer->stop();
                    return true;
                },
                $group !== null ? ['group' => $group] : []
            );
        } finally {
            pcntl_alarm(0);
            pcntl_signal(SIGALRM, SIG_DFL);
            pcntl_async_signals($previousAsync);
        }

        $this->assertSame(1, $calls, 'handler calls');
        $this->assertFalse($pdo->inTransaction());
        $this->assertSame(
            [$eventId],
            array_map('intval', $pdo->query("SELECT event_id FROM {$writes}")->fetchAll(PDO::FETCH_COLUMN)),
            'the handler write stays'
        );
        $row = $group === null
            ? $pdo->query("SELECT processed_at, attempts, last_error FROM {$events} WHERE id = {$eventId}")
                ->fetchAll(PDO::FETCH_ASSOC)
            : $pdo->query("SELECT processed_at, attempts, last_error FROM {$subscriptions} WHERE event_id = {$eventId}")
                ->fetchAll(PDO::FETCH_ASSOC);
        $this->assertCount(1, $row, 'event marked once');
        $this->assertNotNull($row[0]['processed_at'], 'event marked processed');
        $this->assertSame(0, (int) $row[0]['attempts']);
        $this->assertNull($row[0]['last_error']);
    }
}
