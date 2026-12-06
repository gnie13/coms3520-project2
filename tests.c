/*
 * tests.c -- your tests for journal.c
 * COM S 3520 Project 2 (Fall 2026)
 *
 * Build and run:
 *   make tests            build ./tests
 *   ./tests               run every test once
 *   ./tests NAME          run one test
 *   ./tests all 7 100     run every test 100 times, seeds 7 to 106
 *   make simple           run every test on the simple version
 *
 * Adding a test:
 *   1. Write a function static void t_NAME(void), like t_example_immediate
 *      below.
 *   2. Above it, write a comment that names the rule it checks.
 *   3. Add it, with its name and a one-line description, to the tests table
 *      above main.
 * Section 2.6 of the handout lists the tests your tests.c must contain;
 * testlib.h and blockservice.h list the helpers.
 *
 * Rules for every test (Section 2.6):
 *   - Call bs_mode (if needed) and then init_journal once, at the start.
 *   - Use each write_id once, from 1 to 100000.
 *   - Use only the functions in journal.h, blockservice.h and testlib.h:
 *     the autograder builds your tests with its own blockservice.c and
 *     testlib.c.
 *   - When writes are held, make the requests with start_client, not
 *     request: a test thread stuck in request_write never reaches
 *     bs_release.
 *   - End every test by releasing any holds, waiting for every request with
 *     wait_for_writes, and calling check_protocol(BS_CHECK_ALL_DONE), adding
 *     BS_CHECK_FIFO when one client makes all the requests. A test that
 *     returns with writes still pending checks less than it seems, and can
 *     pass on one machine and fail on another.
 */
#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include "testlib.h"

/* Project path. GenAI path: leave this as 0.
 * No-GenAI path: change it to 1 (no-GenAI handout, Section 3.1).
 * The autograder reads this line to choose your rubric, and ./tests prints
 * the path it says on its first line. */
#define NO_GENAI_PATH 0

/* Shorthand for BUFFER_SIZE (journal.h), handy when a test checks a count
 * that depends on the buffer size, as fill_count does. */
#define B BUFFER_SIZE

/* Example. Rule: when every write completes immediately, every request
 * finishes (write_complete is called once for each write) and commits
 * exactly once (one TxE per request). */
static void t_example_immediate(void) {
    bs_mode(BS_IMMEDIATE);      /* before init_journal */
    init_journal();
    for (int id = 1; id <= 10; id++)
        request(id);    /* notes the request, then calls request_write */
    wait_for_writes(10);
    int txe = bs_issued(BS_TXE, BS_ANY);
    TEST_ASSERT(txe == 10,
                "%d txe writes issued for 10 requests, expected 10", txe);
    check_protocol(BS_CHECK_ALL_DONE | BS_CHECK_FIFO);
}

/* protocol_random. Rule: with writes completing in random order, the
 * journaling order holds (TxE only after data, TxB, journal bitmap and
 * journal inode complete; checkpoints only after TxE completes;
 * write_complete only after both checkpoints), at most one request is in
 * each stage, and every request finishes, in request order. */
#define PR_N 250
static void t_protocol_random(void) {
    bs_mode(BS_ASYNC);          /* before init_journal */
    init_journal();
    start_client(1, PR_N);      /* a client thread, so this thread never
                                   blocks in request_write */
    bs_wait_quiet();
    check_protocol(0);          /* stop at the first broken rule */
    wait_for_writes(PR_N);
    check_protocol(BS_CHECK_ALL_DONE | BS_CHECK_FIFO);
}

/* protocol_immediate (not a required test). Rule: the same as
 * protocol_random, with every write completing immediately, inside its
 * issue_* call, on the issuing thread: the journal must not lose those
 * completions or deadlock on them. */
static void t_protocol_immediate(void) {
    bs_mode(BS_IMMEDIATE);
    init_journal();
    start_client(1, PR_N);
    bs_wait_quiet();
    check_protocol(0);
    wait_for_writes(PR_N);
    check_protocol(BS_CHECK_ALL_DONE | BS_CHECK_FIFO);
}

/* txe_delay. Rule: a request is not finished until its TxE completes, and
 * no later request finishes before it: while request 1's TxE is held, no
 * request calls write_complete. After the release, every request finishes
 * correctly and in order. */
static void t_txe_delay(void) {
    bs_mode(BS_ASYNC);
    init_journal();
    bs_hold(BS_TXE, 1);         /* before any request, so TxE(1) cannot
                                   complete first */
    start_client(1, 10);
    bs_wait_quiet();
    check_protocol(0);
    int txe1 = bs_issued(BS_TXE, 1);
    TEST_ASSERT(txe1 == 1,
                "TxE of write 1 issued %d times while held, expected 1 "
                "(request 1 should reach its commit)", txe1);
    int done = bs_write_completes();
    TEST_ASSERT(done == 0,
                "%d requests finished while TxE of write 1 was held, "
                "expected 0", done);
    bs_release(BS_TXE, 1);
    wait_for_writes(10);
    check_protocol(BS_CHECK_ALL_DONE | BS_CHECK_FIFO);
}

/* Helper: wait (polling, which is fine in tests) until write_id's write of
 * this kind has been issued, so a client thread that starts late cannot
 * make a correct journal fail. Each poll also runs the protocol checker, so
 * a broken journal fails at once with the rule it broke instead of waiting
 * here. Fails the test after about 2 seconds. */
static void wait_issued(int kind, int write_id) {
    for (int ms = 0; bs_issued(kind, write_id) == 0; ms++) {
        check_protocol(0);
        if (ms >= 2000)
            test_fail("%s write for write %d was never issued",
                      bs_kind_name(kind), write_id);
        sleep_ms(1);
    }
}

/* hold_each_kind. Rule: the commit barrier. TxE for a request is issued
 * only after all four of its step 1 and 2 writes (data, TxB, journal bitmap,
 * journal inode) have completed, so holding any one of them keeps TxE from
 * being issued and keeps every request from finishing. Each of the four is
 * held in turn, in its own round with its own write_ids; after the release,
 * every request finishes, in order. */
static void t_hold_each_kind(void) {
    bs_mode(BS_ASYNC);
    init_journal();
    for (int k = 0; k < 4; k++) {
        int kind = BS_DATA + k;     /* BS_DATA, BS_TXB, BS_JBITMAP, BS_JINODE */
        int first = 3 * k + 1;      /* this round: requests first..first+2 */
        bs_hold(kind, first);       /* before the client starts */
        start_client(first, 3);
        wait_issued(kind, first);
        bs_wait_quiet();
        check_protocol(0);          /* stop at the first broken rule */
        int txe = bs_issued(BS_TXE, first);
        TEST_ASSERT(txe == 0,
                    "txe issued for write %d while its %s write was held",
                    first, bs_kind_name(kind));
        int txe_all = bs_issued(BS_TXE, BS_ANY);
        TEST_ASSERT(txe_all == 3 * k,
                    "%d txe writes issued with %s of write %d held, "
                    "expected %d (earlier rounds only)",
                    txe_all, bs_kind_name(kind), first, 3 * k);
        int done = bs_write_completes();
        TEST_ASSERT(done == 3 * k,
                    "%d requests finished with %s of write %d held, "
                    "expected %d (earlier rounds only)",
                    done, bs_kind_name(kind), first, 3 * k);
        bs_release(kind, first);
        wait_for_writes(3 * (k + 1));
        check_protocol(0);
    }
    check_protocol(BS_CHECK_ALL_DONE | BS_CHECK_FIFO);
}

/* pipeline. Rule: maximum concurrency between stages. While request 1
 * waits for its TxE (stage 2), request 2 gets through steps 1 and 2: all
 * four of its data and journal writes are issued and complete. */
static void t_pipeline(void) {
    bs_mode(BS_ASYNC);
    init_journal();
    bs_hold(BS_TXE, 1);
    start_client(1, 2);
    wait_issued(BS_TXE, 1);
    bs_wait_quiet();
    check_protocol(0);
    for (int k = BS_DATA; k <= BS_JINODE; k++) {
        int c = bs_completed(k, 2);
        TEST_ASSERT(c == 1,
                    "while TxE of write 1 was held, write 2's %s write "
                    "%s, expected it to complete (steps 1 and 2 of write "
                    "2 should overlap write 1's commit)",
                    bs_kind_name(k),
                    bs_issued(k, 2) ? "was issued but not completed"
                                    : "was never issued");
    }
    int done = bs_write_completes();
    TEST_ASSERT(done == 0,
                "%d requests finished while TxE of write 1 was held, "
                "expected 0", done);
    bs_release(BS_TXE, 1);
    wait_for_writes(2);
    check_protocol(BS_CHECK_ALL_DONE | BS_CHECK_FIFO);
}

/* one_per_stage. Rule: at most one request is in each stage. For each of
 * the three stages in turn, while a request is held in that stage, the next
 * request issues no write of that stage. */
static void t_one_per_stage(void) {
    /* round r holds one write of stage r for request first = 2r + 1 */
    static const int held[3] = { BS_DATA, BS_TXE, BS_BITMAP };
    static const int lo[3]   = { BS_DATA, BS_TXE, BS_BITMAP };
    static const int hi[3]   = { BS_JINODE, BS_TXE, BS_INODE };
    bs_mode(BS_ASYNC);
    init_journal();
    for (int r = 0; r < 3; r++) {
        int first = 2 * r + 1, next = first + 1;
        bs_hold(held[r], first);
        start_client(first, 2);
        wait_issued(held[r], first);
        bs_wait_quiet();
        check_protocol(0);          /* the checker's same-stage rule */
        for (int k = lo[r]; k <= hi[r]; k++) {
            int n = bs_issued(k, next);
            TEST_ASSERT(n == 0,
                        "stage %d: %s issued for write %d while write %d "
                        "was held in that stage (its %s write)",
                        r + 1, bs_kind_name(k), next, first,
                        bs_kind_name(held[r]));
        }
        bs_release(held[r], first);
        wait_for_writes(2 * (r + 1));
    }
    check_protocol(BS_CHECK_ALL_DONE | BS_CHECK_FIFO);
}

/* fill_count. Rule: maximum concurrency and the stuck message. With request
 * 1's TxE held and 3 * B + 5 requests made, exactly FILL_DATA requests have
 * their data write issued (reach stage 1) and exactly FILL_RETURNS calls to
 * request_write return, and "thread stuck because of full buffer" is
 * printed. FILL_DATA and FILL_RETURNS are my predictions, in terms of
 * B = BUFFER_SIZE. */
#define FILL_N       (3 * B + 5)
#define FILL_DATA    (B + 2)
#define FILL_RETURNS (2 * B + 2)
static void t_fill_count(void) {
    bs_mode(BS_ASYNC);
    init_journal();
    bs_hold(BS_TXE, 1);
    start_client(1, FILL_N);
    wait_issued(BS_TXE, 1);
    bs_wait_quiet();
    check_protocol(0);
    int d = bs_issued(BS_DATA, BS_ANY);
    int r = clients_returned();
    TEST_ASSERT(d == FILL_DATA && r == FILL_RETURNS,
                "with TxE of write 1 held: %d data writes issued "
                "(expected %d = B + 2), %d request_write calls returned "
                "(expected %d = 2 * B + 2)",
                d, FILL_DATA, r, FILL_RETURNS);
    TEST_ASSERT(output_contains("thread stuck because of full buffer"),
                "\"thread stuck because of full buffer\" was not printed");
    bs_release(BS_TXE, 1);
    wait_for_writes(FILL_N);
    check_protocol(BS_CHECK_ALL_DONE | BS_CHECK_FIFO);
}

/* fifo. Rule: write_complete is called in request order. A FIFO bug only
 * shows when a buffer holds more than one request, so the test fills the
 * buffers on purpose: with TxE and bitmap of write 1 held, buffers 1 and 2
 * fill; releasing TxE lets buffer 3 fill behind the held bitmap; releasing
 * the bitmap drains everything. */
static void t_fifo(void) {
    bs_mode(BS_ASYNC);
    init_journal();
    bs_hold(BS_TXE, 1);
    bs_hold(BS_BITMAP, 1);
    start_client(1, FILL_N);
    wait_issued(BS_TXE, 1);
    bs_wait_quiet();                /* buffers 1 and 2 fill */
    check_protocol(0);
    bs_release(BS_TXE, 1);
    wait_issued(BS_BITMAP, 1);
    bs_wait_quiet();                /* buffer 3 fills behind bitmap(1) */
    check_protocol(0);
    bs_release(BS_BITMAP, 1);
    wait_for_writes(FILL_N);
    check_protocol(BS_CHECK_ALL_DONE | BS_CHECK_FIFO);
}

/* stress. Rule: with random completion order, perturbation, and several
 * clients calling request_write at the same time, no journaling rule is
 * ever broken (TxE only after the four step 1 and 2 writes complete,
 * checkpoints only after TxE completes, write_complete only after both
 * checkpoints, one request per stage, no write or write_complete twice),
 * and every request finishes all seven writes and write_complete exactly
 * once. Not FIFO: with several clients, the order of requests across
 * clients is not defined. */
#define STRESS_CLIENTS 4
#define STRESS_EACH    100      /* requests per client: 400 in all */
static void stress_run(int mode) {
    bs_mode(mode);
    bs_perturb(20, 100);        /* before init_journal */
    init_journal();
    for (int c = 0; c < STRESS_CLIENTS; c++)   /* 1-100, 1001-1100, ... */
        start_client(1 + c * 1000, STRESS_EACH);
    int total = STRESS_CLIENTS * STRESS_EACH;
    wait_for_writes(total);
    bs_wait_quiet();            /* let any stray extra write show up */
    check_protocol(BS_CHECK_ALL_DONE);
    int done = bs_write_completes();
    TEST_ASSERT(done == total,
                "%d write_complete calls for %d requests", done, total);
}
static void t_stress(void) { stress_run(BS_ASYNC); }

/* stress_immediate (not a required test). Rule: the same as stress, with
 * every write completing immediately, inside its issue_* call on the
 * journal thread that issued it, while several clients make requests. */
static void t_stress_immediate(void) { stress_run(BS_IMMEDIATE); }

/* The tests: { name, function, one-line description }. */
static const test_t tests[] = {
    { "example_immediate", t_example_immediate,
      "immediate completion: 10 requests finish" },
    { "protocol_random", t_protocol_random,
      "random completion order: 250 requests, protocol checker clean" },
    { "protocol_immediate", t_protocol_immediate,
      "immediate completion: 250 requests, protocol checker clean" },
    { "txe_delay", t_txe_delay,
      "TxE(1) held: nothing finishes; after release all 10 finish" },
    { "hold_each_kind", t_hold_each_kind,
      "each step 1-2 write held in turn: no TxE until it completes" },
    { "pipeline", t_pipeline,
      "TxE(1) held: write 2 gets through steps 1 and 2" },
    { "one_per_stage", t_one_per_stage,
      "each stage held in turn: the next request does not enter it" },
    { "fill_count", t_fill_count,
      "TxE(1) held, 3B+5 requests: B+2 reach stage 1, 2B+2 return" },
    { "fifo", t_fifo,
      "buffers filled by holds: write_complete in request order" },
    { "stress", t_stress,
      "random order, perturbation, 4 clients x 100 requests" },
    { "stress_immediate", t_stress_immediate,
      "immediate completion, perturbation, 4 clients x 100 requests" },
};

int main(int argc, char **argv) {
    printf("Path: %s (NO_GENAI_PATH is %d in tests.c)\n",
           NO_GENAI_PATH ? "no-GenAI" : "GenAI", NO_GENAI_PATH);
    int ntests = (int)(sizeof tests / sizeof tests[0]);
    return run_tests(tests, ntests, argc, argv);
}
