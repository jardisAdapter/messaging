<?php

declare(strict_types=1);

/**
 * Consumer worker process for DatabaseConcurrentConsumersTest, DatabaseLockingWorkersTest, DatabaseCrashRecoveryTest,
 * DatabaseSessionLockWorkersTest.
 *
 * Usage: php consume-worker.php '<json config>'
 *   config keys: dsn, user, password, table, subscriptionTable, logTable, topic, worker, group (string|null)
 *   optional switches (absent = false, the behaviour of DatabaseConcurrentConsumersTest):
 *     handlerInTransaction  — DatabaseTransportOptions::$handlerInTransaction
 *     deleteAfterProcessing — DatabaseTransportOptions::$deleteAfterProcessing
 *     handlerOwnTransaction — the handler writes its protocol row inside its own beginTransaction()/commit()
 *     holdInHandler         — after the protocol row, write "IN_HANDLER <event id>\n" to stdout and sleep
 *                             60 s inside the handler (the test kills the process there)
 *
 * Protocol:
 *   - connects, then writes "READY\n" to stdout — the test publishes events only after that
 *   - every handled event writes one row (event_id, worker) into logTable over the same PDO,
 *     then waits 2–5 ms to widen the window in which a second worker could pick the same event
 *   - SIGTERM → DatabaseConsumer::stop(); the current event finishes, the process exits 0
 *   - any error ends the process with exit code 1 and the message on stderr
 */

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnection;
use JardisAdapter\Messaging\Consumer\DatabaseConsumer;

require dirname(__DIR__, 3) . '/vendor/autoload.php';

try {
    $config = json_decode($argv[1] ?? '', true, 512, JSON_THROW_ON_ERROR);
    if (!is_array($config)) {
        throw new InvalidArgumentException('config must be a JSON object');
    }

    $connection = new DatabaseConnection($config['dsn'], $config['user'], $config['password']);
    $connection->connect();
    $pdo = $connection->getClient();

    $consumer = new DatabaseConsumer($connection, new DatabaseTransportOptions(
        table: $config['table'],
        subscriptionTable: $config['subscriptionTable'],
        deleteAfterProcessing: (bool) ($config['deleteAfterProcessing'] ?? false),
        pollingIntervalMs: 10,
        handlerInTransaction: (bool) ($config['handlerInTransaction'] ?? false),
    ));
    $holdInHandler = (bool) ($config['holdInHandler'] ?? false);
    $ownTransaction = (bool) ($config['handlerOwnTransaction'] ?? false);

    pcntl_async_signals(true);
    pcntl_signal(SIGTERM, static function () use ($consumer): void {
        $consumer->stop();
    });

    $log = $pdo->prepare("INSERT INTO {$config['logTable']} (event_id, worker) VALUES (:event_id, :worker)");
    $worker = (string) $config['worker'];

    fwrite(STDOUT, "READY\n");
    fflush(STDOUT);

    $consumer->consume(
        (string) $config['topic'],
        static function (string|array $message, array $metadata) use (
            $pdo,
            $log,
            $worker,
            $holdInHandler,
            $ownTransaction
        ): bool {
            if ($ownTransaction) {
                $pdo->beginTransaction();
            }
            $log->execute(['event_id' => $metadata['id'], 'worker' => $worker]);
            if ($ownTransaction) {
                $pdo->commit();
            }
            if ($holdInHandler) {
                fwrite(STDOUT, "IN_HANDLER {$metadata['id']}\n");
                fflush(STDOUT);
                sleep(60);
            }
            usleep(random_int(2000, 5000));
            return true;
        },
        $config['group'] !== null ? ['group' => (string) $config['group']] : []
    );

    exit(0);
} catch (Throwable $e) {
    fwrite(STDERR, get_class($e) . ': ' . $e->getMessage() . "\n" . $e->getTraceAsString() . "\n");
    exit(1);
}
