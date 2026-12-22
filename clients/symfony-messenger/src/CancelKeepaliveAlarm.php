<?php

declare(strict_types=1);

namespace LessorMQ\Messenger;

use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;

/**
 * Cancels the SIGALRM that --keepalive leaves pending when a worker stops.
 *
 * With --keepalive the console application schedules a SIGALRM every few seconds. When
 * messenger:consume returns, Symfony Console puts the original SIGALRM handler back (the
 * default one, which ends the process) but does not cancel the alarm that is still
 * pending. A worker that takes longer than the seconds left to shut down, after its
 * --time-limit say, is then killed by that alarm: exit 142, "Failed with result 'signal'"
 * under systemd. A stopped worker has nothing left to keep alive.
 */
final class CancelKeepaliveAlarm implements EventSubscriberInterface
{
    public static function getSubscribedEvents(): array
    {
        return [WorkerStoppedEvent::class => 'onWorkerStopped'];
    }

    public function onWorkerStopped(): void
    {
        if (\function_exists('pcntl_alarm')) {
            pcntl_alarm(0);
        }
    }
}
