package models

import (
	"errors"
	"sync"
)

const queueSize = 256

const (
	Q_OK uint8 = iota
	Q_ESIZE
	Q_ECLOSED
)

var ErrQueueClosed = errors.New("error queue closed")

type Queue[T any] struct {
	head, tail uint64

	writec, readc uint32
	closed        bool

	mtx   sync.Mutex
	queue [queueSize]T
}

func CreateQueue[T any]() *Queue[T] {
	q := new(Queue[T])

	return q
}

func (q *Queue[T]) Read(target []T) ([]T, uint8) { // `error` is too heavy, use "enum" of uint8
	q.mtx.Lock()
	defer q.mtx.Unlock()

	if q.tail == q.head {
		if q.closed {
			return nil, Q_ECLOSED
		}
		return nil, Q_ESIZE
	}

	pending := min(q.head-q.tail, uint64(len(target)))
	var empty T
	for i := range pending {
		target[i] = q.queue[q.tail%queueSize]
		q.queue[q.tail%queueSize] = empty
		q.tail += 1
	}

	return target[:pending], Q_OK
}

func (q *Queue[T]) Write(item T) uint8 {
	q.mtx.Lock()
	defer q.mtx.Unlock()

	if q.closed {
		return Q_ECLOSED
	}

	pending := queueSize - (q.head - q.tail)
	if pending == queueSize {
		return Q_ESIZE
	}

	q.queue[q.head%queueSize] = item
	q.head += 1

	return Q_OK
}

/*

int queue_write(Queue* q, cont_t* values, size_t size) {
    u32 head = __atomic_load_n(&q->head, __ATOMIC_RELAXED);
    if (head - q->tail_cache == CW_QUEUE_SIZE) {
        q->tail_cache = __atomic_load_n(&q->tail, __ATOMIC_ACQUIRE);
        if (unlikely(head - q->tail_cache == CW_QUEUE_SIZE))
            return -Q_ESIZE;
    }

    u32 available = CW_QUEUE_SIZE - (head - q->tail_cache);
    u32 pending = size <= available ? size : available;

    for (u32 i = 0; i < pending; ++i)
        q->queue[(head+i) % CW_QUEUE_SIZE] = values[i];

    __atomic_store_n(&q->head, head + pending, __ATOMIC_RELEASE);

    return pending;
}

int queue_read(Queue* q, cont_t* buf, size_t cap) {
    u32 tail = __atomic_load_n(&q->tail, __ATOMIC_RELAXED);
    u32 head = __atomic_load_n(&q->head, __ATOMIC_ACQUIRE);

    if (tail == head) {
        if (unlikely(__atomic_load_n(&q->closed, __ATOMIC_ACQUIRE)))
            return -Q_ECLOSED;
        return -Q_ESIZE;
    }

    u32 pending = (head - tail) <= cap ? (head - tail) : cap;
    for (u32 i = 0; i < pending; ++i)
        buf[i] = q->queue[(tail+i) % CW_QUEUE_SIZE];

    __atomic_store_n(&q->tail, tail + pending, __ATOMIC_RELEASE);

    return pending;
}


*/
