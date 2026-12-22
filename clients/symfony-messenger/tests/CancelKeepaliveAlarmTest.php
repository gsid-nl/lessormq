<?php

declare(strict_types=1);

namespace LessorMQ\Messenger\Tests;

use LessorMQ\Messenger\CancelKeepaliveAlarm;
use LessorMQ\Messenger\LessorMQMessengerBundle;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;

class CancelKeepaliveAlarmTest extends TestCase
{
    public function testItListensForTheWorkerToStop(): void
    {
        $this->assertSame(
            [WorkerStoppedEvent::class => 'onWorkerStopped'],
            CancelKeepaliveAlarm::getSubscribedEvents(),
        );
    }

    public function testAPendingAlarmIsCancelledWhenTheWorkerStops(): void
    {
        if (!\function_exists('pcntl_alarm')) {
            $this->markTestSkipped('needs ext-pcntl');
        }

        pcntl_alarm(30);
        (new CancelKeepaliveAlarm())->onWorkerStopped();

        $this->assertSame(0, pcntl_alarm(0), 'no alarm is left pending');
    }

    public function testTheBundleRegistersItAsAnEventSubscriber(): void
    {
        $container = new ContainerBuilder();
        $container->setParameter('kernel.environment', 'test');
        $container->setParameter('kernel.build_dir', sys_get_temp_dir());
        (new LessorMQMessengerBundle())->getContainerExtension()->load([], $container);

        $definition = $container->getDefinition('lessormq.messenger.cancel_keepalive_alarm');
        $this->assertSame(CancelKeepaliveAlarm::class, $definition->getClass());
        $this->assertTrue($definition->hasTag('kernel.event_subscriber'));
    }
}
