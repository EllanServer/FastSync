package com.fastsync.velocity;

import com.fastsync.preload.PreloadProtocol;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ProxyPreloadCoordinatorTest {

    @Test
    void dispatchesSourceAndTargetTogetherAndCommitsArrival() {
        ProxyConfig config = mock(ProxyConfig.class);
        when(config.isPreloadEnabled()).thenReturn(true);
        when(config.getPreloadTimeoutMs()).thenReturn(5000L);
        when(config.isDebug()).thenReturn(false);
        ProxyPreloadCoordinator coordinator = new ProxyPreloadCoordinator(
            config, LoggerFactory.getLogger("proxy-preload-test"));
        PreloadWebSocketServer transport = mock(PreloadWebSocketServer.class);
        when(transport.isConnected(any())).thenReturn(true);
        List<PreloadProtocol.Message> sent = new CopyOnWriteArrayList<>();
        AtomicReference<UUID> transferId = new AtomicReference<>();
        AtomicReference<PreloadProtocol.Message> sourceCommand = new AtomicReference<>();
        AtomicReference<PreloadProtocol.Message> targetCommand = new AtomicReference<>();
        when(transport.send(any(), any())).thenAnswer(invocation -> {
            String backend = invocation.getArgument(0);
            PreloadProtocol.Message command = invocation.getArgument(1);
            sent.add(command);
            transferId.compareAndSet(null, command.transferId());
            if (command.type() == PreloadProtocol.SOURCE_PREPARE) {
                sourceCommand.set(command);
            } else if (command.type() == PreloadProtocol.TARGET_PRELOAD) {
                targetCommand.set(command);
            } else if (command.type() == PreloadProtocol.SOURCE_COMMITTED) {
                coordinator.onMessage(backend, PreloadProtocol.result(
                    PreloadProtocol.SOURCE_COMMITTED_RESULT, command, true,
                    command.dataVersion(), 0, 0, "CONFIRMED", "version accepted"));
            }
            return CompletableFuture.completedFuture(null);
        });
        coordinator.setTransport(transport);

        UUID player = UUID.randomUUID();
        CompletableFuture<Boolean> preparing = coordinator.prepare(player, "source", "target");

        assertEquals(List.of(PreloadProtocol.SOURCE_PREPARE, PreloadProtocol.TARGET_PRELOAD),
            sent.stream().map(PreloadProtocol.Message::type).toList());
        assertTrue(!preparing.isDone(), "both commands must be in flight before either result is required");

        coordinator.onMessage("target", PreloadProtocol.result(
            PreloadProtocol.TARGET_RESULT, targetCommand.get(), true,
            12, 44, VanillaMasks.INVENTORY, "READY", "loaded"));
        assertTrue(!preparing.isDone(), "target READY alone must not admit the transfer");
        coordinator.onMessage("source", PreloadProtocol.result(
            PreloadProtocol.SOURCE_RESULT, sourceCommand.get(), true,
            12, 0, 0, "READY", "saved"));
        assertTrue(preparing.join());
        coordinator.arrived(player, "target");

        assertEquals(List.of(
            PreloadProtocol.SOURCE_PREPARE,
            PreloadProtocol.TARGET_PRELOAD,
            PreloadProtocol.SOURCE_COMMITTED,
            PreloadProtocol.COMMIT,
            PreloadProtocol.COMMIT),
            sent.stream().map(PreloadProtocol.Message::type).toList());
        assertTrue(sent.stream().allMatch(message -> message.transferId().equals(transferId.get())));
        coordinator.close();
    }

    @Test
    void rollsBackReadyTransferWhenBackendConnectionNeverArrives() throws Exception {
        ProxyConfig config = mock(ProxyConfig.class);
        when(config.isPreloadEnabled()).thenReturn(true);
        when(config.getPreloadTimeoutMs()).thenReturn(150L);
        when(config.isDebug()).thenReturn(false);
        ProxyPreloadCoordinator coordinator = new ProxyPreloadCoordinator(
            config, LoggerFactory.getLogger("proxy-preload-timeout-test"));
        PreloadWebSocketServer transport = mock(PreloadWebSocketServer.class);
        when(transport.isConnected(any())).thenReturn(true);
        List<PreloadProtocol.Message> sent = new CopyOnWriteArrayList<>();
        when(transport.send(any(), any())).thenAnswer(invocation -> {
            String backend = invocation.getArgument(0);
            PreloadProtocol.Message command = invocation.getArgument(1);
            sent.add(command);
            if (command.type() == PreloadProtocol.SOURCE_PREPARE) {
                coordinator.onMessage(backend, PreloadProtocol.result(
                    PreloadProtocol.SOURCE_RESULT, command, true,
                    7, 0, 0, "READY", "saved"));
            } else if (command.type() == PreloadProtocol.TARGET_PRELOAD) {
                coordinator.onMessage(backend, PreloadProtocol.result(
                    PreloadProtocol.TARGET_RESULT, command, true,
                    7, 11, 0, "READY", "loaded"));
            } else if (command.type() == PreloadProtocol.SOURCE_COMMITTED) {
                coordinator.onMessage(backend, PreloadProtocol.result(
                    PreloadProtocol.SOURCE_COMMITTED_RESULT, command, true,
                    command.dataVersion(), 0, 0, "CONFIRMED", "version accepted"));
            }
            return CompletableFuture.completedFuture(null);
        });
        coordinator.setTransport(transport);

        try {
            coordinator.prepare(UUID.randomUUID(), "source", "target").join();
            long waitUntil = System.currentTimeMillis() + 2_000L;
            while (sent.stream().filter(message -> message.type() == PreloadProtocol.CANCEL).count() < 2
                    && System.currentTimeMillis() < waitUntil) {
                Thread.sleep(10L);
            }
            assertEquals(2L, sent.stream()
                .filter(message -> message.type() == PreloadProtocol.CANCEL).count());
        } finally {
            coordinator.close();
        }
    }

    @Test
    void sourceFailureCancelsBothBackendsWithoutWaitingForTargetTimeout() throws Exception {
        ProxyConfig config = mock(ProxyConfig.class);
        when(config.isPreloadEnabled()).thenReturn(true);
        when(config.getPreloadTimeoutMs()).thenReturn(5000L);
        when(config.isDebug()).thenReturn(false);
        ProxyPreloadCoordinator coordinator = new ProxyPreloadCoordinator(
            config, LoggerFactory.getLogger("proxy-preload-failure-test"));
        PreloadWebSocketServer transport = mock(PreloadWebSocketServer.class);
        when(transport.isConnected(any())).thenReturn(true);
        List<PreloadProtocol.Message> sent = new CopyOnWriteArrayList<>();
        AtomicReference<PreloadProtocol.Message> source = new AtomicReference<>();
        when(transport.send(any(), any())).thenAnswer(invocation -> {
            PreloadProtocol.Message command = invocation.getArgument(1);
            sent.add(command);
            if (command.type() == PreloadProtocol.SOURCE_PREPARE) source.set(command);
            return CompletableFuture.completedFuture(null);
        });
        coordinator.setTransport(transport);

        try {
            CompletableFuture<Boolean> preparing = coordinator.prepare(
                UUID.randomUUID(), "source", "target");
            assertFalse(preparing.isDone());
            coordinator.onMessage("source", PreloadProtocol.result(
                PreloadProtocol.SOURCE_RESULT, source.get(), false,
                0, 0, 0, "SAVE_FAILED", "database unavailable"));

            preparing.get(1, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(2L, sent.stream()
                .filter(message -> message.type() == PreloadProtocol.CANCEL)
                .count(), "both backend sessions must be cancelled immediately");
        } finally {
            coordinator.close();
        }
    }

    @Test
    void supersededPreparationCannotResumeItsStaleConnection() throws Exception {
        ProxyConfig config = mock(ProxyConfig.class);
        when(config.isPreloadEnabled()).thenReturn(true);
        when(config.getPreloadTimeoutMs()).thenReturn(5000L);
        when(config.isDebug()).thenReturn(false);
        ProxyPreloadCoordinator coordinator = new ProxyPreloadCoordinator(
            config, LoggerFactory.getLogger("proxy-preload-supersede-test"));
        PreloadWebSocketServer transport = mock(PreloadWebSocketServer.class);
        when(transport.isConnected(any())).thenReturn(true);
        when(transport.send(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        coordinator.setTransport(transport);

        try {
            UUID player = UUID.randomUUID();
            CompletableFuture<Boolean> first = coordinator.prepare(
                player, "source", "target-a");
            CompletableFuture<Boolean> second = coordinator.prepare(
                player, "source", "target-b");

            assertFalse(first.get(1, java.util.concurrent.TimeUnit.SECONDS),
                "the superseded connection event must not resume");
            assertFalse(second.isDone(), "the newest transfer remains authoritative");
        } finally {
            coordinator.close();
        }
    }

    @Test
    void websocketDisconnectCompletesAsSafeFallback() throws Exception {
        ProxyConfig config = mock(ProxyConfig.class);
        when(config.isPreloadEnabled()).thenReturn(true);
        when(config.getPreloadTimeoutMs()).thenReturn(5000L);
        when(config.isDebug()).thenReturn(false);
        ProxyPreloadCoordinator coordinator = new ProxyPreloadCoordinator(
            config, LoggerFactory.getLogger("proxy-preload-disconnect-test"));
        PreloadWebSocketServer transport = mock(PreloadWebSocketServer.class);
        when(transport.isConnected(any())).thenReturn(true);
        when(transport.send(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        coordinator.setTransport(transport);

        try {
            CompletableFuture<Boolean> preparing = coordinator.prepare(
                UUID.randomUUID(), "source", "target");
            coordinator.onDisconnected("target");

            assertTrue(preparing.get(1, java.util.concurrent.TimeUnit.SECONDS),
                "transport loss must resume through normal synchronization");
        } finally {
            coordinator.close();
        }
    }

    /** Avoid pulling backend-only VanillaFieldMask into the proxy artifact test. */
    private static final class VanillaMasks {
        private static final long INVENTORY = 1L;
    }
}
