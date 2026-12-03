<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Integration\Consumer;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Consumer\DatabaseConsumer;
use JardisAdapter\Messaging\Factory\ConnectionFactory;
use JardisAdapter\Messaging\Handler\Database\BuildNotifyChannel;
use JardisAdapter\Messaging\Publisher\DatabasePublisher;
use JardisAdapter\Messaging\Tests\Support\Database\TransportDatabase;
use JardisSupport\Contract\Messaging\Exception\ConsumerException;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;

/**
 * Waking per LISTEN/NOTIFY on a real PostgreSQL.
 *
 * - A waiting consumer is woken by DatabasePublisher's notification (another process publishes ~300 ms after the
 *   start) well before its polling interval of 5000 ms — with and without `handlerInTransaction`, and for a topic
 *   of 255 characters with `"`, spaces and an umlaut.
 * - An event stored without a notification (raw INSERT) is still found by polling (≤ polling + 1500 ms).
 * - Publishing inside an open transaction of a plain PDO (via fromPdo()): a second session listening on the channel
 *   gets no notification before the COMMIT, exactly one after it, none after a ROLLBACK.
 * - The consumer's session listens on no channel after consume() ended — normally and by an exception.
 * A safety alarm stops a consumer after 15 s, so a broken wake-up fails instead of hanging.
 */
class DatabasePostgresNotifyTest extends TestCase
{
    private const EVENTS = 'pn_events';
    private const SUBSCRIPTIONS = 'pn_subscriptions';
    private const SAFETY_ALARM_S = 15;
    private const PUBLISHER = __DIR__ . '/../../Support/Database/publish-delayed.php';

    private PDO $pdo;
    /** @var array{dsn: string, user: string, password: string, schema: string} */
    private array $config;

    protected function setUp(): void
    {
        $this->config = TransportDatabase::config('pgsql');
        $this->pdo = new PDO($this->config['dsn'], $this->config['user'], $this->config['password']);
        $this->pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
        TransportDatabase::createTables($this->pdo, 'pgsql', self::EVENTS, self::SUBSCRIPTIONS);
    }

    protected function tearDown(): void
    {
        if ($this->pdo->inTransaction()) {
            $this->pdo->rollBack();
        }
        TransportDatabase::dropTables($this->pdo, self::SUBSCRIPTIONS, self::EVENTS);
    }

    /**
     * @return array<string, array{0: string, 1: bool}>
     */
    public static function wakeCases(): array
    {
        return [
            'default options' => ['OrderCreated', false],
            'handlerInTransaction' => ['OrderCreated', true],
            'topic: 255 chars, quote, space, umlaut' => [str_repeat('x', 229) . 'Order "Created" für Kunden', false],
        ];
    }

    #[DataProvider('wakeCases')]
    public function testNotificationWakesTheWaitingConsumer(string $topic, bool $handlerInTransaction): void
    {
        if ($topic !== 'OrderCreated') {
            $this->assertSame(255, mb_strlen($topic));
        }
        $options = new DatabaseTransportOptions(
            table: self::EVENTS,
            subscriptionTable: self::SUBSCRIPTIONS,
            pollingIntervalMs: 5000,
            handlerInTransaction: $handlerInTransaction,
        );

        [$received, $handledAt, $publishedAt] = $this->consumeWhilePublishing($options, $topic, raw: false);

        $latencyMs = ($handledAt - $publishedAt) * 1000;
        fwrite(STDERR, sprintf("NOTIFY-LATENCY %s: %.1f ms\n", $handlerInTransaction ? 'option' : 'default', $latencyMs));
        $this->assertSame('{"order": 7}', $received);
        $this->assertLessThan(1000, $latencyMs, 'handled within 1000 ms of the publish');
    }

    public function testEventWithoutNotificationIsFoundByPolling(): void
    {
        $options = new DatabaseTransportOptions(
            table: self::EVENTS,
            subscriptionTable: self::SUBSCRIPTIONS,
            pollingIntervalMs: 1500,
        );

        [$received, $handledAt, $publishedAt] = $this->consumeWhilePublishing($options, 'OrderCreated', raw: true);

        $latencyMs = ($handledAt - $publishedAt) * 1000;
        fwrite(STDERR, sprintf("POLL-LATENCY raw insert: %.1f ms\n", $latencyMs));
        $this->assertSame('{"order": 7}', $received);
        $this->assertLessThanOrEqual(3000, $latencyMs, 'found by polling within polling + 1500 ms');
    }

    public function testNotificationGoesOutWithTheCommitOnly(): void
    {
        $listener = $this->listenerOn('OrderCreated');
        $publisher = new DatabasePublisher(
            (new ConnectionFactory())->fromPdo($this->pdo),
            new DatabaseTransportOptions(table: self::EVENTS),
        );

        $this->pdo->beginTransaction();
        $publisher->publish('OrderCreated', '{"order": 1}');
        $this->assertSame(0, $this->countNotifications($listener, 200), 'no notification before COMMIT');
        $this->pdo->commit();

        $this->assertSame(1, $this->countNotifications($listener, 1000), 'one notification after COMMIT');
    }

    public function testNoNotificationAfterRollback(): void
    {
        $listener = $this->listenerOn('OrderCreated');
        $publisher = new DatabasePublisher(
            (new ConnectionFactory())->fromPdo($this->pdo),
            new DatabaseTransportOptions(table: self::EVENTS),
        );

        $this->pdo->beginTransaction();
        $publisher->publish('OrderCreated', '{"order": 1}');
        $this->pdo->rollBack();

        $this->assertSame(0, $this->countNotifications($listener, 200), 'no notification after ROLLBACK');
        $this->assertSame(0, (int) $this->pdo->query('SELECT COUNT(*) FROM ' . self::EVENTS)->fetchColumn());
    }

    public function testConsumerListensOnNoChannelAfterConsumeEnded(): void
    {
        $connection = (new ConnectionFactory())->fromPdo($this->pdo);
        $options = new DatabaseTransportOptions(table: self::EVENTS, subscriptionTable: self::SUBSCRIPTIONS);
        (new DatabasePublisher($connection, $options))->publish('OrderCreated', '{"order": 1}');
        $consumer = new DatabaseConsumer($connection, $options);
        $listeningInHandler = [];

        $handler = function () use ($consumer, &$listeningInHandler): bool {
            $listeningInHandler = $this->listeningChannels();
            $consumer->stop();
            return true;
        };
        $this->withSafetyAlarm($consumer, fn () => $consumer->consume('OrderCreated', $handler));

        $this->assertSame([(new BuildNotifyChannel($options))('OrderCreated')], $listeningInHandler);
        $this->assertSame([], $this->listeningChannels());
    }

    public function testConsumerListensOnNoChannelAfterConsumeEndedByAnException(): void
    {
        $consumer = new DatabaseConsumer(
            (new ConnectionFactory())->fromPdo($this->pdo),
            new DatabaseTransportOptions(table: 'pn_missing_events'),
        );

        try {
            $this->withSafetyAlarm($consumer, fn () => $consumer->consume('OrderCreated', static fn (): bool => true));
            $this->fail('consume() must end with a ConsumerException');
        } catch (ConsumerException $e) {
            $this->assertStringContainsString('pn_missing_events', $e->getMessage());
        }

        $this->assertSame([], $this->listeningChannels());
    }

    /**
     * API probe for the report: which notification API the PHP runtime offers and whether the driver method is
     * deprecated. Asserts only that one of the two APIs exists.
     */
    public function testPhpNotificationApiProbe(): void
    {
        $deprecated = false;
        set_error_handler(static function () use (&$deprecated): bool {
            $deprecated = true;
            return true;
        }, E_DEPRECATED);
        try {
            $callable = is_callable([$this->pdo, 'pgsqlGetNotify']);
            if ($callable) {
                $this->pdo->pgsqlGetNotify(PDO::FETCH_ASSOC, 0);
            }
        } finally {
            restore_error_handler();
        }
        $subclass = class_exists(\Pdo\Pgsql::class);
        $connected = $subclass ? PDO::connect($this->config['dsn'], $this->config['user'], $this->config['password']) : null;

        fwrite(STDERR, sprintf(
            "API-PROBE php=%s pgsqlGetNotify=%s deprecated=%s Pdo\\Pgsql=%s newPdoIsSubclass=%s connectGetNotify=%s\n",
            PHP_VERSION,
            $callable ? 'yes' : 'no',
            $deprecated ? 'yes' : 'no',
            $subclass ? 'yes' : 'no',
            $subclass && $this->pdo instanceof \Pdo\Pgsql ? 'yes' : 'no',
            $connected !== null && method_exists($connected, 'getNotify') ? 'yes' : 'no',
        ));
        $this->assertTrue($callable || $connected !== null);
    }

    /**
     * Starts publish-delayed.php, consumes until the first event and returns [message, handled at, published at].
     *
     * @return array{0: string|array<mixed>, 1: float, 2: float}
     */
    private function consumeWhilePublishing(DatabaseTransportOptions $options, string $topic, bool $raw): array
    {
        $consumer = new DatabaseConsumer((new ConnectionFactory())->fromPdo($this->pdo), $options);
        $env = getenv();
        $env['XDEBUG_MODE'] = 'off';
        $config = [
            'dsn' => $this->config['dsn'],
            'user' => $this->config['user'],
            'password' => $this->config['password'],
            'table' => self::EVENTS,
            'topic' => $topic,
            'payload' => '{"order": 7}',
            'delayMs' => 300,
            'raw' => $raw,
        ];
        $process = proc_open(
            [PHP_BINARY, '-d', 'xdebug.mode=off', self::PUBLISHER, json_encode($config, JSON_THROW_ON_ERROR)],
            [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
            $pipes,
            null,
            $env
        );
        if (!is_resource($process)) {
            throw new RuntimeException('proc_open failed for publish-delayed.php');
        }

        $received = null;
        $handledAt = 0.0;
        try {
            // the handler is built outside the arrow function: `fn` captures by value, the references must not
            $handler = static function (string|array $message) use ($consumer, &$received, &$handledAt): bool {
                $handledAt = microtime(true);
                $received = $message;
                $consumer->stop();
                return true;
            };
            $this->withSafetyAlarm($consumer, fn () => $consumer->consume($topic, $handler));
        } finally {
            $stdout = (string) stream_get_contents($pipes[1]);
            $stderr = (string) stream_get_contents($pipes[2]);
            foreach ($pipes as $pipe) {
                fclose($pipe);
            }
            $exit = proc_close($process);
        }

        $this->assertSame(0, $exit, "publish-delayed.php failed: {$stderr}");
        $this->assertSame(1, preg_match('/^PUBLISHED (\d+\.\d+)$/m', $stdout, $match), "stdout: {$stdout}");
        $this->assertNotNull($received, 'safety alarm fired: the event was never handled');

        return [$received, $handledAt, (float) $match[1]];
    }

    private function withSafetyAlarm(DatabaseConsumer $consumer, callable $consume): void
    {
        $previousAsync = pcntl_async_signals(true);
        pcntl_signal(SIGALRM, static fn () => $consumer->stop());
        pcntl_alarm(self::SAFETY_ALARM_S);
        try {
            $consume();
        } finally {
            pcntl_alarm(0);
            pcntl_signal(SIGALRM, SIG_DFL);
            pcntl_async_signals($previousAsync);
        }
    }

    private function listenerOn(string $topic): PDO
    {
        $listener = new PDO($this->config['dsn'], $this->config['user'], $this->config['password']);
        $listener->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
        $channel = (new BuildNotifyChannel(new DatabaseTransportOptions(table: self::EVENTS)))($topic);
        $listener->exec("LISTEN {$channel}");

        return $listener;
    }

    /**
     * Counts the notifications arriving within $timeoutMs (then drains without waiting).
     */
    private function countNotifications(PDO $listener, int $timeoutMs): int
    {
        set_error_handler(static fn (): bool => true, E_DEPRECATED);
        try {
            $count = 0;
            $wait = $timeoutMs;
            while ($listener->pgsqlGetNotify(PDO::FETCH_ASSOC, $wait) !== false) {
                $count++;
                $wait = 0;
            }
            return $count;
        } finally {
            restore_error_handler();
        }
    }

    /**
     * @return list<string>
     */
    private function listeningChannels(): array
    {
        return $this->pdo->query('SELECT pg_listening_channels()')->fetchAll(PDO::FETCH_COLUMN);
    }
}
