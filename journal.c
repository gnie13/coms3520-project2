/*
 * journal.c -- metadata journaling as a three-stage pipeline
 * COM S 3520 Project 2 (Fall 2026)
 *
 * Overall approach
 *
 * Requests flow through three threads connected by three bounded buffers:
 *
 *   request_write -> buf1 -> thread 1 -> buf2 -> thread 2 -> buf3 -> thread 3
 *                            data, TxB,          TxE                bitmap, inode,
 *                            jbitmap, jinode                        write_complete
 *
 * request_write only puts the write_id into buffer 1; it waits only when
 * buffer 1 is full. Each thread loops forever: take the oldest request from
 * its input buffer, issue that stage's writes, wait for all of them to
 * complete, then put the request into its output buffer (thread 3 calls
 * write_complete instead).
 *
 * Buffers. Each buffer is the semaphore bounded buffer of OSTEP 31.4: a
 * circular array of BUFFER_SIZE write_ids with three semaphores, empty (free
 * slots, starts at BUFFER_SIZE), full (filled slots, starts at 0) and mutex
 * (starts at 1, protects the array and the fill and use indexes). A thread
 * always waits on empty or full before it takes mutex, and never blocks
 * while holding mutex, so a waiting producer can never keep the consumer
 * from freeing a slot.
 *
 * Waiting for writes. Each stage has its own completion semaphore (done1,
 * done2, done3, all starting at 0), posted only by that stage's completion
 * functions: data, TxB, journal bitmap and journal inode post done1; TxE
 * posts done2; bitmap and inode post done3. After issuing n writes, the
 * stage's thread waits on its semaphore n times. A semaphore counts posts,
 * so a completion that arrives before the wait, even inside the issue_*
 * call on the same thread, is not lost. Separate semaphores keep one
 * stage's completions from satisfying another stage's wait.
 *
 * Avoiding race conditions. The only shared data are the buffers, which are
 * read and written only while holding their mutex, and the semaphores.
 * Each stage has exactly one thread, so at most one request is in each
 * stage, and every post on a stage's semaphore belongs to the request that
 * stage is working on (completion functions do not need write_id). Because
 * each buffer is FIFO and each stage has one thread, requests can never pass
 * each other: write_complete is called in request order.
 *
 * Journaling order. Thread 1 puts a request into buffer 2 only after its
 * four step 1 and 2 writes have completed, so TxE is never issued early;
 * thread 2 puts it into buffer 3 only after TxE has completed, so the
 * checkpoint writes never start before the commit; thread 3 calls
 * write_complete only after both checkpoint writes have completed.
 *
 * Maximum concurrency. The three stages work on different requests at the
 * same time. A thread waits only when its input buffer is empty (sem_wait
 * on full), when its issued writes have not completed (sem_wait on its done
 * semaphore), or when its output buffer is full (sem_wait on empty). It
 * finishes its own writes before it waits for output space, so a full
 * output buffer never delays the writes it could already be doing. The only
 * other wait is for a buffer's mutex, which is held for a few instructions
 * and never across a blocking wait. When thread 1 or thread 2 finds its
 * output buffer full (sem_trywait on empty fails), it prints "thread stuck
 * because of full buffer" and then waits.
 *
 * Deadlock. Completion functions only post; they never wait, so with
 * immediate completion (inside issue_*, on the issuing thread) they return
 * at once. No thread holds a mutex while it waits. Thread 3 has no output
 * buffer, so it always drains buffer 3, which frees thread 2, which frees
 * thread 1, which frees the clients: there is no cycle of waits.
 *
 * No busy waiting: every wait is a blocking sem_wait.
 */
#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include "journal.h"

/* A bounded buffer of write_ids (OSTEP 31.4). */
struct buffer {
    int items[BUFFER_SIZE];
    int fill, use;          /* next slot to put into, next slot to get from */
    sem_t empty;            /* free slots, starts at BUFFER_SIZE */
    sem_t full;             /* filled slots, starts at 0 */
    sem_t mutex;            /* 1 = free; protects items, fill and use */
};

static struct buffer buf1;  /* request buffer: request_write -> thread 1 */
static struct buffer buf2;  /* journal-metadata-completed: thread 1 -> 2 */
static struct buffer buf3;  /* journal-commit-completed: thread 2 -> 3 */

static sem_t done1;         /* posted by data, TxB, jbitmap, jinode */
static sem_t done2;         /* posted by TxE */
static sem_t done3;         /* posted by bitmap, inode */

static void buffer_init(struct buffer *b) {
    b->fill = 0;
    b->use = 0;
    sem_init(&b->empty, 0, BUFFER_SIZE);
    sem_init(&b->full, 0, 0);
    sem_init(&b->mutex, 0, 1);
}

/* Put id into b, waiting if b is full. If report_stuck is set (threads 1
 * and 2), a full buffer prints the stuck message, once, before the wait. */
static void put(struct buffer *b, int id, int report_stuck) {
    if (sem_trywait(&b->empty) != 0) {          /* no free slot: full */
        if (report_stuck)
            printf("thread stuck because of full buffer\n");
        sem_wait(&b->empty);                    /* output buffer full */
    }
    sem_wait(&b->mutex);
    b->items[b->fill] = id;
    b->fill = (b->fill + 1) % BUFFER_SIZE;
    sem_post(&b->mutex);
    sem_post(&b->full);
}

/* Take the oldest id from b, waiting if b is empty. */
static int get(struct buffer *b) {
    sem_wait(&b->full);                         /* input buffer empty */
    sem_wait(&b->mutex);
    int id = b->items[b->use];
    b->use = (b->use + 1) % BUFFER_SIZE;
    sem_post(&b->mutex);
    sem_post(&b->empty);
    return id;
}

/* Wait for n completions of this stage's writes. */
static void wait_done(sem_t *done, int n) {
    for (int i = 0; i < n; i++)
        sem_wait(done);                         /* issued writes not done */
}

/* Thread 1, journal-metadata-write: steps 1 and 2. */
static void *journal_metadata_write(void *arg) {
    (void)arg;
    for (;;) {
        int id = get(&buf1);
        issue_write_data(id);
        issue_journal_txb(id);
        issue_journal_bitmap(id);
        issue_journal_inode(id);
        wait_done(&done1, 4);
        put(&buf2, id, 1);
    }
    return NULL;
}

/* Thread 2, journal-commit-write: step 3. */
static void *journal_commit_write(void *arg) {
    (void)arg;
    for (;;) {
        int id = get(&buf2);
        issue_journal_txe(id);
        wait_done(&done2, 1);
        put(&buf3, id, 1);
    }
    return NULL;
}

/* Thread 3, checkpoint-metadata: step 4, then write_complete. */
static void *checkpoint_metadata(void *arg) {
    (void)arg;
    for (;;) {
        int id = get(&buf3);
        issue_write_bitmap(id);
        issue_write_inode(id);
        wait_done(&done3, 2);
        write_complete(id);
    }
    return NULL;
}

static void start_thread(void *(*fn)(void *)) {
    pthread_t t;
    if (pthread_create(&t, NULL, fn, NULL) != 0) {
        fprintf(stderr, "journal: pthread_create failed\n");
        exit(1);
    }
    pthread_detach(t);
}

/* Create the three buffers, the completion semaphores and the three
 * threads. Called once, before any request. */
void init_journal(void) {
    buffer_init(&buf1);
    buffer_init(&buf2);
    buffer_init(&buf3);
    sem_init(&done1, 0, 0);
    sem_init(&done2, 0, 0);
    sem_init(&done3, 0, 0);
    start_thread(journal_metadata_write);
    start_thread(journal_commit_write);
    start_thread(checkpoint_metadata);
}

/* Put the request into buffer 1 and return; waits only if buffer 1 is
 * full. A client is not thread 1 or 2, so it prints no stuck message. */
void request_write(int write_id) {
    put(&buf1, write_id, 0);
}

/* Completion functions. Called by the block service from any thread, in
 * any order, possibly inside the issue_* call that started the write. Each
 * only posts its stage's semaphore and never waits. */
void write_data_complete(int write_id)     { (void)write_id; sem_post(&done1); }
void journal_txb_complete(int write_id)    { (void)write_id; sem_post(&done1); }
void journal_bitmap_complete(int write_id) { (void)write_id; sem_post(&done1); }
void journal_inode_complete(int write_id)  { (void)write_id; sem_post(&done1); }
void journal_txe_complete(int write_id)    { (void)write_id; sem_post(&done2); }
void write_bitmap_complete(int write_id)   { (void)write_id; sem_post(&done3); }
void write_inode_complete(int write_id)    { (void)write_id; sem_post(&done3); }
