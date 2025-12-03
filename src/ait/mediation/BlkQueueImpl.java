package ait.mediation;

import java.util.LinkedList;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public class BlkQueueImpl<T> implements BlkQueue<T> {

    private final LinkedList<T> queue = new LinkedList<>();
    private final int maxSize;

    private final Lock mutex = new ReentrantLock();
    private final Condition producerWait = mutex.newCondition();
    private final Condition consumerWait = mutex.newCondition();

    public BlkQueueImpl(int maxSize) {
        this.maxSize = maxSize;
    }

    @Override
    public void push(T message) {
        mutex.lock();
        try {
            while (queue.size() == maxSize) {
                try {
                    producerWait.await();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
            queue.addLast(message);
            consumerWait.signal();
        } finally {
            mutex.unlock();
        }
    }

    @Override
    public T pop() {
        mutex.lock();
        try {
            while (queue.size() == 0) {
                try {
                    consumerWait.await();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
            T message = queue.removeFirst();
            producerWait.signal();
            return message;
        } finally {
            mutex.unlock();
        }
    }
}
