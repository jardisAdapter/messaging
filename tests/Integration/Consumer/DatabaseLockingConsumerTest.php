<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Integration\Consumer;

use Closure;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnection;
use JardisAdapter\Messaging\Consumer\DatabaseConsumer;
use JardisAdapter\Messaging\Publisher\DatabasePublisher;
use JardisAdapter\Messaging\Tests\Support\Database\FakeRunInTransaction;
use JardisAdapter\Messaging\Tests\Support\Database\TransportDatabase;
use JardisSupport\Contract\Messaging\Exception\ConsumerException;
use PDO;
use PDOException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * DatabaseConsumer with `handlerInTransaction: true` against a real PostgreSQL and MariaDB, in one process.
 *
 * Every case publishes its events, runs the consumer until the handler stops it and then reads the event
 * row (fan-out: the group's subscription row) and the rows the handler wrote into a write table. A safety
 * alarm stops every consumer after 10 s, so a hanging case fails instead of blocking the suite.
 */
class DatabaseLockingConsumerTest extends TestCase
{
    private const TOPIC = 'OrderCreated';
    private const GROUP = 'billing';
    private const SAFETY_ALARM_S = 10;

    private string $database = '';
    private string $events = '';
    private string $subscriptions = '';
    private string $writes = '';
    private ?DatabaseConnection $connection = null;
    private ?DatabaseConnection $second = null;
    private ?PDO $pdo = null;
    /** @var list<string> */
    private array $cleanup = [];

    protected function tearDown(): void
    {
        if ($this->pdo !== null) {
            $this->pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
            if ($this->pdo->inTransaction()) {
                $this->pdo->rollBack();
            }
            TransportDatabase::dropTables($this->pdo, $this->writes, $this->subscriptions, $this->events);
            foreach ($this->cleanup as $statement) {
                $this->pdo->exec($statement);
            }
        }
        $this->connection?->disconnect();
        $this->second?->disconnect();
        $this->pdo = null;
    }

    /**
     * @return array<string, array{0: string}>
     */
    public static function databases(): array
    {
        return ['pgsql' => ['pgsql'], 'mariadb' => ['mariadb']];
    }

    // -------------------------------------------------------------------------
    // A26 — a failed handler is rolled back before the attempt is counted
    // -------------------------------------------------------------------------

    /**
     * @return array<string, array{0: string, 1: ?string, 2: bool}>
     */
    public static function failedHandlerCases(): array
    {
        $cases = [];
        foreach (['pgsql', 'mariadb'] as $db) {
            $cases["{$db}, point-to-point, failure after the bracket"] = [$db, null, false];
            $cases["{$db}, point-to-point, failure inside the bracket"] = [$db, null, true];
            $cases["{$db}, fan-out, failure after the bracket"] = [$db, self::GROUP, false];
        }

        return $cases;
    }

    /**
     * The handler writes through FakeRunInTransaction (savepoint inside the worker transaction) and then fails
     * with a PDOException — after the bracket released its savepoint, or inside it. On PostgreSQL the worker
     * transaction is aborted then; counting the attempt without rolling back to the handler savepoint first
     * fails with SQLSTATE 25P02, on MariaDB the handler's write would stay.
     */
    #[DataProvider('failedHandlerCases')]
    public function testFailedHandlerIsRolledBackBeforeTheAttemptIsCounted(
        string $database,
        ?string $group,
        bool $failInside,
    ): void {
        $pdo = $this->setUpDatabase($database);
        [$first, $next] = $this->publish(2);
        $door = new FakeRunInTransaction($pdo);
        $thrown = '';

        $this->consumeWithOption($group, $next, function (array $metadata) use ($pdo, $door, $first, $failInside, &$thrown): bool {
            $id = (int) $metadata['id'];
            try {
                $door('door', function () use ($pdo, $id, $first, $failInside): void {
                    $this->write($id);
                    if ($id === $first && $failInside) {
                        $pdo->exec('SELECT * FROM jm_no_such_table');
                    }
                });
                if ($id === $first) {
                    $pdo->exec('SELECT * FROM jm_no_such_table');
                }
            } catch (PDOException $e) {
                $thrown = $e->getMessage();
                throw $e;
            }

            return true;
        });

        $this->assertNotSame('', $thrown);
        $this->assertSame(['processed' => false, 'attempts' => 1, 'last_error' => $thrown], $this->state($first, $group));
        $this->assertSame(0, $this->writesOf($first), 'the failed attempt left its write behind');
        $this->assertSame(['processed' => true, 'attempts' => 0, 'last_error' => null], $this->state($next, $group));
        $this->assertSame(1, $this->writesOf($next));
        $this->assertFalse($pdo->inTransaction());
    }

    // -------------------------------------------------------------------------
    // Handler cases (a)–(h)
    // -------------------------------------------------------------------------

    /**
     * @return array<string, array{0: string, 1: string, 2: bool, 3: int, 4: int, 5: ?string}>
     *         database, case, processed, attempts, writes kept, last_error contains
     */
    public static function handlerCases(): array
    {
        $cases = [];
        foreach (['pgsql', 'mariadb'] as $db) {
            $cases["{$db}, (a) PDOException"] = [$db, 'pdo-exception', false, 1, 0, 'jm_no_such_table'];
            $cases["{$db}, (b) handler commits"] = [$db, 'commit', true, 0, 1, null];
            $cases["{$db}, (c) handler rolls back"] = [$db, 'rollback', true, 0, 0, null];
            $cases["{$db}, (d) handler begins a transaction"] = [$db, 'begin', false, 1, 0, 'active transaction'];
            $cases["{$db}, (g) handler returns false"] = [$db, 'false', false, 1, 0, 'Handler returned false'];
            $cases["{$db}, (h) handler uses RunInTransaction"] = [$db, 'run-in-transaction', true, 0, 1, null];
        }
        $cases['mariadb, (e) DDL in the handler'] = ['mariadb', 'ddl', true, 0, 1, null];
        $cases['pgsql, (f) handler swallows a PDOException'] = ['pgsql', 'swallow', false, 1, 0, '25P02'];

        return $cases;
    }

    /**
     * Event 1 runs the case, event 2 is a plain successful handler: the loop goes on after every case.
     */
    #[DataProvider('handlerCases')]
    public function testHandlerCase(
        string $database,
        string $case,
        bool $processed,
        int $attempts,
        int $writesKept,
        ?string $lastErrorContains,
    ): void {
        $pdo = $this->setUpDatabase($database);
        [$first, $next] = $this->publish(2);
        $ddlTable = $this->events . '_ddl';
        $this->cleanup[] = "DROP TABLE IF EXISTS {$ddlTable}";

        $this->consumeWithOption(null, $next, function (array $metadata) use ($pdo, $case, $first, $ddlTable): bool {
            $id = (int) $metadata['id'];
            if ($id !== $first) {
                $this->write($id);
                return true;
            }

            switch ($case) {
                case 'pdo-exception':
                    $this->write($id);
                    $pdo->exec('SELECT * FROM jm_no_such_table');
                    return true;
                case 'commit':
                    $this->write($id);
                    $pdo->commit();
                    return true;
                case 'rollback':
                    $this->write($id);
                    $pdo->rollBack();
                    return true;
                case 'begin':
                    $this->write($id);
                    $pdo->beginTransaction();
                    return true;
                case 'false':
                    $this->write($id);
                    return false;
                case 'run-in-transaction':
                    (new FakeRunInTransaction($pdo))('door', fn () => $this->write($id));
                    return true;
                case 'ddl':
                    $this->write($id);
                    $pdo->exec("CREATE TABLE {$ddlTable} (x INT)");
                    return true;
                case 'swallow':
                    $this->write($id);
                    try {
                        $pdo->exec('SELECT * FROM jm_no_such_table');
                    } catch (PDOException) {
                        // swallowed on purpose: the PostgreSQL transaction stays aborted
                    }
                    return true;
            }
            $this->fail("unknown case {$case}");
        });

        $state = $this->state($first, null);
        $this->assertSame($processed, $state['processed'], "processed — last_error: {$state['last_error']}");
        $this->assertSame($attempts, $state['attempts'], "attempts — last_error: {$state['last_error']}");
        if ($lastErrorContains === null) {
            $this->assertNull($state['last_error']);
        } else {
            $this->assertStringContainsString($lastErrorContains, (string) $state['last_error']);
        }
        $this->assertSame($writesKept, $this->writesOf($first), 'writes of event 1 kept');
        $this->assertSame(['processed' => true, 'attempts' => 0, 'last_error' => null], $this->state($next, null));
        $this->assertSame(1, $this->writesOf($next));
        $this->assertFalse($pdo->inTransaction());
    }

    // -------------------------------------------------------------------------
    // Transaction cases (a)–(c)
    // -------------------------------------------------------------------------

    /**
     * (a) Marking fails (a trigger rejects processed_at): the loop ends with a ConsumerException, the worker
     * transaction is rolled back (inTransaction() false, the handler's write gone) and a second consumer gets
     * the event.
     */
    #[DataProvider('databases')]
    public function testMarkFailureRollsBackAndAnotherConsumerGetsTheEvent(string $database): void
    {
        $pdo = $this->setUpDatabase($database);
        [$event] = $this->publish(1);
        $dropTrigger = $this->blockMarking();

        try {
            // The handler does not stop the consumer: after stop() consume() drops database errors (Bestand).
            $this->consumeWithOption(null, 0, function (array $metadata): bool {
                $this->write((int) $metadata['id']);
                return true;
            });
            $this->fail('ConsumerException expected');
        } catch (ConsumerException $e) {
            $this->assertStringContainsString('mark blocked', $e->getMessage());
        }

        $this->assertFalse($pdo->inTransaction());
        $this->assertSame(0, $this->writesOf($event));
        $this->assertSame(['processed' => false, 'attempts' => 0, 'last_error' => null], $this->state($event, null));

        $pdo->exec($dropTrigger);
        $this->second = new DatabaseConnection(...array_values(array_slice(TransportDatabase::config($database), 0, 3)));
        $got = [];
        $this->consumeWithOption(null, $event, function (array $metadata) use (&$got): bool {
            $got[] = (int) $metadata['id'];
            return true;
        }, $this->second);

        $this->assertSame([$event], $got);
        $this->assertTrue($this->state($event, null)['processed']);
    }

    /**
     * (b) A transaction the caller opened before consume() is used, never committed: after the outer
     * rollBack() nothing is marked and the handler's write is gone.
     */
    #[DataProvider('databases')]
    public function testOpenCallerTransactionIsNeverCommitted(string $database): void
    {
        $pdo = $this->setUpDatabase($database);
        [$event] = $this->publish(1);

        $pdo->beginTransaction();
        $this->consumeWithOption(null, $event, function (array $metadata): bool {
            $this->write((int) $metadata['id']);
            return true;
        });

        $this->assertTrue($pdo->inTransaction(), 'the caller transaction is still open');
        $pdo->rollBack();

        $this->assertSame(['processed' => false, 'attempts' => 0, 'last_error' => null], $this->state($event, null));
        $this->assertSame(0, $this->writesOf($event));
    }

    /**
     * (c) Without PDO::ERRMODE_EXCEPTION the option refuses to work: ConsumerException, the handler never runs.
     */
    #[DataProvider('databases')]
    public function testWithoutErrmodeExceptionTheConsumerRefuses(string $database): void
    {
        $pdo = $this->setUpDatabase($database);
        [$event] = $this->publish(1);
        $pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_SILENT);
        $called = false;

        try {
            $this->consumeWithOption(null, $event, function () use (&$called): bool {
                $called = true;
                return true;
            });
            $this->fail('ConsumerException expected');
        } catch (ConsumerException $e) {
            $this->assertStringContainsString('ERRMODE_EXCEPTION', $e->getMessage());
        } finally {
            $pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
        }

        $this->assertFalse($called);
        $this->assertFalse($pdo->inTransaction());
    }

    // -------------------------------------------------------------------------
    // Overlap with the option (form of DatabaseOverlapConsumerTest)
    // -------------------------------------------------------------------------

    /**
     * While consumer 1 is inside its handler for E1, consumer 2 on a second connection runs: E1 is locked,
     * so consumer 2 skips it and gets E2.
     */
    #[DataProvider('databases')]
    public function testSecondConsumerSkipsTheLockedEvent(string $database): void
    {
        $this->setUpDatabase($database);
        [$e1, $e2] = $this->publish(2);
        $this->second = new DatabaseConnection(...array_values(array_slice(TransportDatabase::config($database), 0, 3)));
        $this->assertNotNull($this->connection);
        $consumer1 = new DatabaseConsumer($this->connection, $this->options());
        $consumer2 = new DatabaseConsumer($this->second, $this->options());

        /** @var list<array{0: int, 1: string}> $log */
        $log = [];
        $this->withSafetyAlarm([$consumer1, $consumer2], function () use ($consumer1, $consumer2, &$log): void {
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
        });

        $this->assertSame([[$e1, 'consumer1'], [$e2, 'consumer2']], $log);
        $this->assertTrue($this->state($e1, null)['processed']);
        $this->assertTrue($this->state($e2, null)['processed']);
    }

    // -------------------------------------------------------------------------
    // SQLite ignores the option
    // -------------------------------------------------------------------------

    public function testSqliteIgnoresTheOption(): void
    {
        $this->database = 'sqlite';
        $this->events = 'domain_events';
        $this->subscriptions = 'domain_event_subscriptions';
        $this->writes = 'lk_writes';
        $this->connection = new DatabaseConnection('sqlite::memory:');
        $this->connection->connect();
        $this->pdo = $this->connection->getClient();
        $this->pdo->exec((string) file_get_contents(__DIR__ . '/../../../resources/sql/sqlite.sql'));
        $this->pdo->exec("CREATE TABLE {$this->writes} (event_id BIGINT NOT NULL)");
        [$first, $next] = $this->publish(2);

        $this->consumeWithOption(null, $next, function (array $metadata) use ($first): bool {
            $this->write((int) $metadata['id']);
            return (int) $metadata['id'] !== $first;
        });

        // No worker transaction: the write of the failed attempt stays, as without the option.
        $this->assertSame(['processed' => false, 'attempts' => 1, 'last_error' => 'Handler returned false'], $this->state($first, null));
        $this->assertSame(1, $this->writesOf($first));
        $this->assertTrue($this->state($next, null)['processed']);
        $this->assertFalse($this->pdo->inTransaction());
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private function setUpDatabase(string $database): PDO
    {
        $this->database = $database;
        $prefix = 'lk_' . ($database === 'pgsql' ? 'pg' : 'maria');
        $this->events = "{$prefix}_events";
        $this->subscriptions = "{$prefix}_subscriptions";
        $this->writes = "{$prefix}_writes";

        $config = TransportDatabase::config($database);
        $this->connection = new DatabaseConnection($config['dsn'], $config['user'], $config['password']);
        $this->connection->connect();
        $this->pdo = $this->connection->getClient();
        TransportDatabase::dropTables($this->pdo, $this->writes);
        TransportDatabase::createTables($this->pdo, $database, $this->events, $this->subscriptions);
        $this->pdo->exec("CREATE TABLE {$this->writes} (event_id BIGINT NOT NULL)");

        return $this->pdo;
    }

    private function options(): DatabaseTransportOptions
    {
        return new DatabaseTransportOptions(
            table: $this->events,
            subscriptionTable: $this->subscriptions,
            pollingIntervalMs: 0,
            handlerInTransaction: true,
        );
    }

    /**
     * @return list<int> ids of the published events, ascending
     */
    private function publish(int $count): array
    {
        $this->assertNotNull($this->connection);
        $publisher = new DatabasePublisher($this->connection, $this->options());
        for ($i = 1; $i <= $count; $i++) {
            $this->assertTrue($publisher->publish(self::TOPIC, json_encode(['order' => $i], JSON_THROW_ON_ERROR)));
        }

        return array_map('intval', $this->db()->query("SELECT id FROM {$this->events} ORDER BY id")
            ->fetchAll(PDO::FETCH_COLUMN));
    }

    /**
     * Runs a consumer with the option until the handler has seen $stopAfterId (0: never stops by itself).
     *
     * @param Closure(array<string, mixed>): bool $handler
     */
    private function consumeWithOption(
        ?string $group,
        int $stopAfterId,
        Closure $handler,
        ?DatabaseConnection $connection = null,
    ): void {
        $connection ??= $this->connection;
        $this->assertNotNull($connection);
        $consumer = new DatabaseConsumer($connection, $this->options());

        $this->withSafetyAlarm([$consumer], static function () use ($consumer, $group, $stopAfterId, $handler): void {
            $consumer->consume(
                self::TOPIC,
                static function (string|array $message, array $metadata) use ($consumer, $stopAfterId, $handler): bool {
                    if ((int) $metadata['id'] === $stopAfterId) {
                        $consumer->stop();
                    }
                    return $handler($metadata);
                },
                $group !== null ? ['group' => $group] : []
            );
        });
    }

    /**
     * @param list<DatabaseConsumer> $consumers
     */
    private function withSafetyAlarm(array $consumers, Closure $run): void
    {
        $alarmFired = false;
        $previousAsync = pcntl_async_signals(true);
        pcntl_signal(SIGALRM, static function () use ($consumers, &$alarmFired): void {
            $alarmFired = true;
            foreach ($consumers as $consumer) {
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

        $this->assertFalse($alarmFired, 'safety alarm fired: the consumer did not stop');
    }

    private function write(int $eventId): void
    {
        $this->db()->exec("INSERT INTO {$this->writes} (event_id) VALUES ({$eventId})");
    }

    private function writesOf(int $eventId): int
    {
        return (int) $this->db()->query("SELECT COUNT(*) FROM {$this->writes} WHERE event_id = {$eventId}")
            ->fetchColumn();
    }

    /**
     * @return array{processed: bool, attempts: int, last_error: ?string}
     */
    private function state(int $eventId, ?string $group): array
    {
        $stmt = $group === null
            ? $this->db()->prepare("SELECT processed_at, attempts, last_error FROM {$this->events} WHERE id = :id")
            : $this->db()->prepare(
                "SELECT processed_at, attempts, last_error FROM {$this->subscriptions} "
                . "WHERE event_id = :id AND consumer_group = :grp"
            );
        $stmt->execute($group === null ? ['id' => $eventId] : ['id' => $eventId, 'grp' => $group]);
        $row = $stmt->fetch(PDO::FETCH_ASSOC);
        $this->assertIsArray($row, "no row for event {$eventId}");

        return [
            'processed' => $row['processed_at'] !== null,
            'attempts' => (int) $row['attempts'],
            'last_error' => $row['last_error'] !== null ? (string) $row['last_error'] : null,
        ];
    }

    /**
     * Installs a trigger that rejects setting processed_at; returns the statement that removes it.
     */
    private function blockMarking(): string
    {
        $trigger = "{$this->events}_block_mark";
        if ($this->database === 'pgsql') {
            $this->cleanup[] = "DROP FUNCTION IF EXISTS {$trigger}()";
            $this->db()->exec(
                "CREATE OR REPLACE FUNCTION {$trigger}() RETURNS trigger LANGUAGE plpgsql AS "
                . "\$\$ BEGIN RAISE EXCEPTION 'mark blocked'; END \$\$"
            );
            $this->db()->exec(
                "CREATE TRIGGER {$trigger} BEFORE UPDATE ON {$this->events} FOR EACH ROW "
                . "WHEN (NEW.processed_at IS NOT NULL) EXECUTE FUNCTION {$trigger}()"
            );

            return "DROP TRIGGER {$trigger} ON {$this->events}";
        }

        $this->db()->exec(
            "CREATE TRIGGER {$trigger} BEFORE UPDATE ON {$this->events} FOR EACH ROW BEGIN "
            . "IF NEW.processed_at IS NOT NULL THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'mark blocked'; "
            . "END IF; END"
        );

        return "DROP TRIGGER {$trigger}";
    }

    private function db(): PDO
    {
        $this->assertNotNull($this->pdo);
        return $this->pdo;
    }
}
