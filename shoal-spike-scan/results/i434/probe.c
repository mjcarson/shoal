/*
 * Item 434's lab probe: one cpu timed continuously, a short stretch of fixed work between two reads of the monotonic
 * clock, every gap past a bound kept with its times, so a stall a shard met can be held against another cpu at the
 * same moment. `mem` chases dependent loads through a 64 MiB ring, past either of europa's caches of 32 MiB, so it
 * stalls with memory itself; `alu` multiplies in registers, so it stalls only with its cpu: an interrupt there, a
 * task run in its place, or an SMI, which stops every cpu.
 *
 *     gcc -O2 -o probe probe.c && ./probe <cpu> <mem|alu> <bound ns> <out>
 *
 * It runs until SIGINT or SIGTERM, then writes one line `P <kind> <cpu> <began> <ended> <stretches> <longest>` and a
 * line `G <start> <end>` for every gap past the bound, both on the monotonic clock, the clock bpftrace's nsecs and the
 * driver's long windows are read on. Built and run by x21-host.sh's trace leg on spare cpus; never merged anywhere.
 */
#define _GNU_SOURCE
#include <sched.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* the ring's slots, 64 MiB of them */
#define SLOTS (16u << 20)
/* the most gaps kept, every one pre-touched so keeping one never faults */
#define KEPT (1u << 20)

/* set by a signal, read by the loop */
static volatile sig_atomic_t stop;

/* ask the loop to end */
static void on_signal(int signal) {
    (void)signal;
    stop = 1;
}

/* the monotonic clock's nanoseconds */
static uint64_t now(void) {
    struct timespec at;
    clock_gettime(CLOCK_MONOTONIC, &at);
    return (uint64_t)at.tv_sec * 1000000000ull + (uint64_t)at.tv_nsec;
}

int main(int argc, char **argv) {
    /* the cpu, the kind of work and the bound, and the file the gaps go to */
    if (argc != 5) {
        fprintf(stderr, "probe <cpu> <mem|alu> <bound ns> <out>\n");
        return 2;
    }
    int cpu = atoi(argv[1]);
    int mem = strcmp(argv[2], "mem") == 0;
    uint64_t bound = strtoull(argv[3], NULL, 10);
    /* pinned to its cpu before anything is made */
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    if (sched_setaffinity(0, sizeof set, &set) != 0) {
        perror("sched_setaffinity");
        return 1;
    }
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    /* the ring, one cycle through every slot in a random order (Sattolo's), each slot naming the next */
    uint32_t *ring = NULL;
    if (mem) {
        ring = malloc((size_t)SLOTS * sizeof *ring);
        if (ring == NULL) {
            perror("malloc");
            return 1;
        }
        for (uint32_t slot = 0; slot < SLOTS; slot++) {
            ring[slot] = slot;
        }
        uint64_t state = 0x9E3779B97F4A7C15ull;
        for (uint32_t slot = SLOTS - 1; slot > 0; slot--) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            uint32_t pick = (uint32_t)(state % slot);
            uint32_t held = ring[slot];
            ring[slot] = ring[pick];
            ring[pick] = held;
        }
    }
    /* the gaps past the bound, kept until the end */
    uint64_t (*gaps)[2] = malloc((size_t)KEPT * sizeof *gaps);
    if (gaps == NULL) {
        perror("malloc");
        return 1;
    }
    memset(gaps, 0, (size_t)KEPT * sizeof *gaps);
    size_t kept = 0;
    uint64_t stretches = 0, longest = 0, acc = 1;
    uint32_t at = (uint32_t)(((uint64_t)cpu * 2654435761ull) % SLOTS);
    uint64_t began = now(), last = began;
    while (!stop) {
        /* the work: sixteen dependent loads, about 1.5 µs, or 64 dependent multiplies, about 0.2 µs */
        if (mem) {
            for (int step = 0; step < 16; step++) {
                at = ring[at];
            }
        } else {
            for (uint64_t step = 0; step < 64; step++) {
                acc = acc * 6364136223846793005ull + step;
            }
        }
        /* the gap since the last read, kept past the bound */
        uint64_t read = now();
        uint64_t gap = read - last;
        if (gap > bound && kept < KEPT) {
            gaps[kept][0] = last;
            gaps[kept][1] = read;
            kept++;
        }
        if (gap > longest) {
            longest = gap;
        }
        last = read;
        stretches++;
    }
    /* what was kept, written once the loop is done */
    FILE *out = fopen(argv[4], "w");
    if (out == NULL) {
        perror("fopen");
        return 1;
    }
    fprintf(out, "P %s %d %llu %llu %llu %llu %llu\n", argv[2], cpu, (unsigned long long)began,
            (unsigned long long)last, (unsigned long long)stretches, (unsigned long long)longest,
            (unsigned long long)(at + acc));
    for (size_t gap = 0; gap < kept; gap++) {
        fprintf(out, "G %llu %llu\n", (unsigned long long)gaps[gap][0], (unsigned long long)gaps[gap][1]);
    }
    fclose(out);
    return 0;
}
