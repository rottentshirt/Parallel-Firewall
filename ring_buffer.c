// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
#include <stdlib.h>
#include <pthread.h>

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	/* TODO: implement ring_buffer_init */
	if (cap == 0 || ring == NULL)
		return -1;
	ring->data = malloc(cap);	// alocare memorie
	//verif alocare corecta??

	// initializari campuri
	ring->cap = cap;
	ring->write_pos = 0;
	ring->read_pos = 0;
	ring->len = 0;
	ring->status = 0;

	// init lock, not_empty, not_full si verif corectitudine
	if (pthread_mutex_init(&ring->lock, NULL) != 0)
		return -1;
	if (pthread_cond_init(&ring->not_empty, NULL) != 0)
		return -1;
	if (pthread_cond_init(&ring->not_full, NULL) != 0)
		return -1;
	return 1;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: implement ring_buffer_enqueue */
	if (ring == NULL || data == NULL || size == 0 || size > ring->cap)
		return -1;

	pthread_mutex_lock(&ring->lock);

	// astept pana e spatiu sau bufferu se opreste
	while (ring->status == 0 && (ring->len + size > ring->cap))
		pthread_cond_wait(&ring->not_full, &ring->lock);

	if (ring->status == 1) {
		pthread_mutex_unlock(&ring->lock);
		return -1;
	}
	// copiere pe chunk-uri daca e prea mare
	size_t copy_chunk = ring->cap - ring->write_pos;

	if (copy_chunk >= size) {
		memcpy(ring->data + ring->write_pos, data, size);
	} else {
		memcpy(ring->data + ring->write_pos, (char *)data, copy_chunk);
		memcpy(ring->data, (char *)data + copy_chunk, size - copy_chunk);
	}
	ring->write_pos = (ring->write_pos + size) % ring->cap;	// wrap-around
	ring->len += size;	// increment len

	pthread_cond_broadcast(&ring->not_empty);
	pthread_mutex_unlock(&ring->lock);

	return (ssize_t)size;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: Implement ring_buffer_dequeue */
	// similar enqueue ca logica
	if (ring == NULL || data == NULL || size == 0 || size > ring->cap)
		return -1;

	pthread_mutex_lock(&ring->lock);

	while (ring->len < size && ring->status == 0)
		pthread_cond_wait(&ring->not_empty, &ring->lock);

	if (ring->len < size && ring->status == 1) {
		pthread_mutex_unlock(&ring->lock);
		return -1;
	}
	size_t copy_chunk = ring->cap - ring->read_pos;

	if (copy_chunk >= size) {
		memcpy((char *)data, ring->data + ring->read_pos, size);
	} else {
		memcpy((char *)data, ring->data + ring->read_pos, copy_chunk);
		memcpy((char *)data + copy_chunk, ring->data, size - copy_chunk);
	}
	ring->read_pos = (ring->read_pos + size) % ring->cap;	// wrap-around
	ring->len -= size;	// updatare len

	pthread_cond_signal(&ring->not_full);
	pthread_mutex_unlock(&ring->lock);

	return (ssize_t)size;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_destroy */
	if (ring == NULL)
		return;

	// daca avem data in ring
	free(ring->data);
	ring->data = NULL;

	pthread_mutex_destroy(&ring->lock);
	pthread_cond_destroy(&ring->not_empty);
	pthread_cond_destroy(&ring->not_full);

	// aici si un = 0 la toate
	ring->len = ring->cap = ring->read_pos = ring->write_pos = ring->status = 0;
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_stop */
	if (ring == NULL)
		return;
	pthread_mutex_lock(&ring->lock);
	ring->status = 1; //stopped

	pthread_cond_broadcast(&ring->not_empty);
	pthread_cond_broadcast(&ring->not_full);
	pthread_mutex_unlock(&ring->lock);
}
