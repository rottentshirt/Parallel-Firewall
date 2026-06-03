/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef __SO_CONSUMER_H__
#define __SO_CONSUMER_H__

#include <stdio.h>

#include "ring_buffer.h"
#include "packet.h"

typedef struct so_consumer_ctx_t {
	struct so_ring_buffer_t *producer_rb;

	FILE *out_file;
    /* TODO: add synchronization primitives for timestamp ordering */
	pthread_mutex_t *order_lock;	// pt ordonare
	pthread_mutex_t *log_lock;		// pt scriere in log
	pthread_cond_t *consumer_wait;

	unsigned long *global_turn;	// variabila "globala" pt retinere rand
	unsigned long *curr_turn;	// cine e la rand acum (cine ruleaza)
	unsigned long my_turn;
} so_consumer_ctx_t;

int create_consumers(pthread_t *tids,
					int num_consumers,
					so_ring_buffer_t *rb,
					const char *out_filename);

#endif /* __SO_CONSUMER_H__ */
