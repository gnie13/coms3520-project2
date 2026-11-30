/*
 * journal.c -- correct for one request at a time (Checkpoint 2)
 * COM S 3520 Project 2 (Fall 2026)
 *
 * Overall approach (this checkpoint; it is replaced by the three-thread
 * pipeline in Checkpoint 3):
 *
 * request_write does all four journaling steps itself, on the caller's
 * thread, and waits for each step's writes to complete before it starts the
 * next step. Two semaphores do all the coordination:
 *
 *   done           starts at 0. Every completion function posts it once and
 *                  does nothing else. After issuing a step's n writes,
 *                  request_write waits on it n times. A semaphore counts
 *                  posts, so a completion that arrives before the wait, even
 *                  inside the issue_* call that started the write, is not
 *                  lost: the later sem_wait finds it already counted.
 *   one_at_a_time  starts at 1 and is used as a lock around the whole of
 *                  request_write, so only one request is in the journal at a
 *                  time when several clients call request_write. Because of
 *                  it, and because each step waits for every one of its
 *                  posts before the next step issues anything, done is 0 at
 *                  the start of each step and every post belongs to the step
 *                  that is waiting.
 *
 * The waits enforce the journaling order: TxE is issued only after data,
 * TxB, journal bitmap and journal inode have all completed; the bitmap and
 * inode checkpoints only after TxE completed; write_complete only after both
 * checkpoints completed. write_complete is called before one_at_a_time is
 * released, so requests finish in the order they entered.
 *
 * Race conditions: the only shared state is the two semaphores; there are no
 * shared flags or counters to read or write unprotected.
 *
 * Deadlock: a completion function never waits for anything. With immediate
 * completion it runs inside issue_*, on the thread that holds one_at_a_time;
 * it only posts done, which never blocks, so it returns and the later wait
 * goes straight through.
 *
 * No busy waiting: every wait is a blocking sem_wait.
 *
 * Concurrency: none yet. One request at a time, start to finish; the pipeline
 * comes in Checkpoint 3.
 */
#include <semaphore.h>
#include <stdio.h>
#include "journal.h"

static sem_t done;            /* one post per completed write */
static sem_t one_at_a_time;   /* 1 = no request in the journal */

/* Called once, before any request. */
void init_journal(void) {
    sem_init(&done, 0, 0);
    sem_init(&one_at_a_time, 0, 1);
}

/* Wait for n completions (n writes this step issued). */
static void wait_done(int n) {
    for (int i = 0; i < n; i++)
        sem_wait(&done);
}

/* Called by the file system (or a test client) to request a write. Returns
 * once the request has finished all four steps and write_complete has been
 * called. */
void request_write(int write_id) {
    sem_wait(&one_at_a_time);

    // steps 1 and 2: write data and journal metadata, wait for all four
    issue_write_data(write_id);
    issue_journal_txb(write_id);
    issue_journal_bitmap(write_id);
    issue_journal_inode(write_id);
    wait_done(4);

    // step 3: commit by writing TxE, wait for it to complete
    issue_journal_txe(write_id);
    wait_done(1);

    // step 4: checkpoint the metadata, wait for both
    issue_write_bitmap(write_id);
    issue_write_inode(write_id);
    wait_done(2);

    // tell the file system the write is complete, still in order
    write_complete(write_id);

    sem_post(&one_at_a_time);
}

/* Completion functions. The block service calls each one when the matching
 * write has completed, from any thread, in any order, possibly inside the
 * issue_* call that started it. Each only posts done: it must never wait,
 * or immediate completion would deadlock on the issuing thread. write_id is
 * not needed, because only one request's writes are outstanding at a time. */
void journal_txb_complete(int write_id)    { (void)write_id; sem_post(&done); }
void journal_bitmap_complete(int write_id) { (void)write_id; sem_post(&done); }
void journal_inode_complete(int write_id)  { (void)write_id; sem_post(&done); }
void write_data_complete(int write_id)     { (void)write_id; sem_post(&done); }
void journal_txe_complete(int write_id)    { (void)write_id; sem_post(&done); }
void write_bitmap_complete(int write_id)   { (void)write_id; sem_post(&done); }
void write_inode_complete(int write_id)    { (void)write_id; sem_post(&done); }
