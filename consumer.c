// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"

void consumer_thread(so_consumer_ctx_t *ctx);

void *adapt(void *arg)	// wrapper ca nu pot casturi la apel
{
	so_consumer_ctx_t *ctx = (so_consumer_ctx_t *)arg;

	consumer_thread(ctx);
	return NULL;
}

void consumer_thread(so_consumer_ctx_t *ctx)
{
	/* TODO: implement consumer thread */
	so_packet_t *pk = malloc(sizeof(so_packet_t));

	do {
		pthread_mutex_lock(ctx->order_lock);	// lock - order
		ssize_t ret = ring_buffer_dequeue(ctx->producer_rb, (void *)pk, PKT_SZ);

		if (ret < 0 && ctx->producer_rb->status) {
			// pt stopped sau ret invalid
			pthread_mutex_unlock(ctx->order_lock);
			break;
		}
		// my_turn in functie de de global_turn
		ctx->my_turn = (*ctx->global_turn)++;

		pthread_mutex_unlock(ctx->order_lock);	// unlock - order

		so_action_t action = process_packet(pk);
		unsigned long hash = packet_hash(pk);

		pthread_mutex_lock(ctx->log_lock);		// lock - log
		while (ctx->my_turn != *ctx->curr_turn)	// asteapta rand
			pthread_cond_wait(ctx->consumer_wait, ctx->log_lock);

		// scriere log + fflush pt pb cu timer la scriere
		fprintf(ctx->out_file, "%s %016lx %lu\n", RES_TO_STR(action),
				hash, pk->hdr.timestamp);
		fflush(ctx->out_file);
		pthread_cond_broadcast(ctx->consumer_wait);
		(*ctx->curr_turn)++;
		pthread_mutex_unlock(ctx->log_lock);	// unlock - log
	} while (1);

	// free-uri??
	free(pk);
}

int create_consumers(pthread_t *tids,
					 int num_consumers,
					 struct so_ring_buffer_t *rb,
					 const char *out_filename)
{
	FILE *out_file = fopen(out_filename, "w");

	if (!out_file)
		return -1;
	so_consumer_ctx_t *ctx_arr = malloc(sizeof(so_consumer_ctx_t) * num_consumers);

	// verificare alocare (nu pare neaparat pt checker dar anyway)
	if (!ctx_arr) {
		fclose(out_file);
		return -1;
	}

	// alocare memorie pt campuri
	pthread_mutex_t *shared = malloc(sizeof(*shared));
	pthread_mutex_t *order_lock = malloc(sizeof(*order_lock));
	pthread_cond_t *consumer_wait = malloc(sizeof(*consumer_wait));

	unsigned long *global_turn = malloc(sizeof(unsigned long));
	unsigned long *curr_turn = malloc(sizeof(unsigned long));

	// verificari corectitudine alocare malloc?

	// init
	pthread_mutex_init(shared, NULL);
	pthread_mutex_init(order_lock, NULL);
	pthread_cond_init(consumer_wait, NULL);

	*global_turn = 0;
	*curr_turn = 0;

	for (int i = 0; i < num_consumers; i++) {
		/*
		 * TODO: Launch consumer threads
		 **/
		ctx_arr[i].producer_rb = rb;
		ctx_arr[i].out_file = out_file;
		ctx_arr[i].log_lock = shared; // share one lock

		ctx_arr[i].order_lock = order_lock;
		ctx_arr[i].consumer_wait = consumer_wait;
		ctx_arr[i].global_turn = global_turn;
		ctx_arr[i].curr_turn = curr_turn;
		ctx_arr[i].my_turn = 0;		// nu conteaza ca ia val global_turn oricum

		pthread_create(&tids[i], NULL, adapt, &ctx_arr[i]);
	}
	// free-uri??
	return num_consumers;
	// fclose(out_file);
}
