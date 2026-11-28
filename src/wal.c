/*
 * wal.c - O log (write-ahead log) com group commit.
 *
 * Implemente todas as funções deste arquivo.
 *
 * VOCÊ DEVE ALTERAR ESTE ARQUIVO.
 */

#include <stdlib.h>
#include <string.h>
#include "wal.h"

void wal_init(wal_t *self, disk_t *disk)
{
    self->disk = disk;
    self->capacity = config.buffer_size;
    self->count = 0;
    self->head = 0;
    self->tail = 0;
    self->next_lsn = 0;
    self->durable_lsn = -1;
    self->stopping = 0;
    self->finished = 0;
    self->buffer = malloc(self->capacity * sizeof(log_record_t));
    self->batch = malloc(self->capacity * sizeof(log_record_t));

    pthread_mutex_init(&self->mutex, NULL);
    pthread_cond_init(&self->not_empty, NULL);
    pthread_cond_init(&self->not_full, NULL);
    pthread_cond_init(&self->state_changed, NULL);

    plog("[wal] Initialized\n");
}

void wal_finalize(wal_t *self)
{
    pthread_cond_destroy(&self->state_changed);
    pthread_cond_destroy(&self->not_full);
    pthread_cond_destroy(&self->not_empty);
    pthread_mutex_destroy(&self->mutex);
    free(self->batch);
    free(self->buffer);

    plog("[wal] Finalized\n");
}

long wal_append(wal_t *self, const char *from, const char *to, int amount)
{
    pthread_mutex_lock(&self->mutex);

    while (self->count == self->capacity)
        pthread_cond_wait(&self->not_full, &self->mutex);

    log_record_t *record = &self->buffer[self->tail];
    record->lsn = self->next_lsn++;
    strncpy(record->from, from, KEY_LEN - 1);
    record->from[KEY_LEN - 1] = '\0';
    strncpy(record->to, to, KEY_LEN - 1);
    record->to[KEY_LEN - 1] = '\0';
    record->amount = amount;

    self->tail = (self->tail + 1) % self->capacity;
    self->count++;
    long lsn = record->lsn;

    pthread_cond_signal(&self->not_empty);
    pthread_mutex_unlock(&self->mutex);
    return lsn;
}

void wal_wait_durable(wal_t *self, long lsn)
{
    pthread_mutex_lock(&self->mutex);
    while (self->durable_lsn < lsn)
        pthread_cond_wait(&self->state_changed, &self->mutex);
    pthread_mutex_unlock(&self->mutex);
}

void wal_shutdown(wal_t *self)
{
    pthread_mutex_lock(&self->mutex);
    self->stopping = 1;
    pthread_cond_broadcast(&self->not_empty);

    while (!self->finished)
        pthread_cond_wait(&self->state_changed, &self->mutex);

    pthread_mutex_unlock(&self->mutex);
}

void * wal_writer_run(void *arg)
{
    wal_t *self = (wal_t *) arg;

    plog("[wal] Log writer is now running!\n");

    while (1) {
        pthread_mutex_lock(&self->mutex);

        while (self->count == 0 && !self->stopping)
            pthread_cond_wait(&self->not_empty, &self->mutex);

        if (self->count == 0 && self->stopping) {
            self->finished = 1;
            pthread_cond_broadcast(&self->state_changed);
            pthread_mutex_unlock(&self->mutex);
            break;
        }

        unsigned int n = self->count;
        for (unsigned int i = 0; i < n; i++) {
            self->batch[i] = self->buffer[self->head];
            self->head = (self->head + 1) % self->capacity;
        }
        self->count = 0;
        pthread_cond_broadcast(&self->not_full);
        pthread_mutex_unlock(&self->mutex);

        disk_write_batch(self->disk, self->batch, n);

        pthread_mutex_lock(&self->mutex);
        self->durable_lsn = disk_durable_lsn(self->disk);
        pthread_cond_broadcast(&self->state_changed);
        pthread_mutex_unlock(&self->mutex);
    }

    plog("[wal] Log writer has finished!\n");
    return NULL;
}
