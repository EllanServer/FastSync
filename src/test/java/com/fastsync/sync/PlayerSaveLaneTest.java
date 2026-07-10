package com.fastsync.sync;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PlayerSaveLaneTest {

    @Test
    void playerSaveLocksAreFair() {
        assertTrue(SyncManager.createPlayerSaveLock().isFair());
    }

    @Test
    void onlineSaveCannotBargeAheadOfQueuedFinalSave() throws Exception {
        ReentrantLock lane = SyncManager.createPlayerSaveLock();
        CountDownLatch finalAcquired = new CountDownLatch(1);
        CountDownLatch releaseFinal = new CountDownLatch(1);
        lane.lock();

        Thread finalSave = Thread.ofPlatform().name("final-save-waiter").start(() -> {
            lane.lock();
            try {
                finalAcquired.countDown();
                releaseFinal.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                lane.unlock();
            }
        });

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!lane.hasQueuedThread(finalSave) && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertTrue(lane.hasQueuedThread(finalSave), "final save did not enter the lane queue");

        lane.unlock();
        boolean onlineAcquired = SyncManager.tryEnterOnlineSaveLane(lane);
        try {
            assertFalse(onlineAcquired, "online save barged ahead of queued final save");
            assertTrue(finalAcquired.await(5, TimeUnit.SECONDS));
        } finally {
            if (onlineAcquired) lane.unlock();
            releaseFinal.countDown();
            finalSave.join(5_000);
        }
        assertFalse(finalSave.isAlive());
    }
}
