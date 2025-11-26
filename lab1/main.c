#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>

struct Monitor {
    pthread_mutex_t mutex;
    pthread_cond_t cond;

    int ready;
    void *data;
};

void monitor_init(struct Monitor* monitor) {
    pthread_mutex_init(&monitor->mutex, NULL);
    pthread_cond_init(&monitor->cond, NULL);
    monitor->ready = 0;
    monitor->data = NULL;
}

void monitor_destroy(struct Monitor* monitor) {
    pthread_mutex_destroy(&monitor->mutex);
    pthread_cond_destroy(&monitor->cond);
}

void* producer_func(void* m) {
    struct Monitor* monitor = (struct Monitor*)m;

    int counter = 0;
    int payload = 0;

    while (1) {
        sleep(1);

        pthread_mutex_lock(&monitor->mutex);
        if (monitor->ready == 1) {
            pthread_mutex_unlock(&monitor->mutex);
            continue;
        }

        payload = ++counter;
        monitor->data = &payload;
        printf("Send event № %d\n", payload);

        monitor->ready = 1;
        printf("provided\n");
        pthread_cond_signal(&monitor->cond);
        pthread_mutex_unlock(&monitor->mutex);
    }
    return NULL;
}

void* consumer_func(void* m) {
    struct Monitor* monitor = (struct Monitor*)m;

    while (1) {
        pthread_mutex_lock(&monitor->mutex);
        while (monitor->ready == 0) {
            pthread_cond_wait(&monitor->cond, &monitor->mutex);
            printf("awoke\n");
        }
        monitor->ready = 0;
        printf("consumed event № %d\n", *(int *)monitor->data);
        pthread_cond_signal(&monitor->cond);
        pthread_mutex_unlock(&monitor->mutex);
    }
    return NULL;
}

int main() {
    struct Monitor monitor;
    monitor_init(&monitor);

    pthread_t producer, consumer;

    pthread_create(&producer, NULL, producer_func, &monitor);
    pthread_create(&consumer, NULL, consumer_func, &monitor);

    pthread_join(producer, NULL);
    pthread_join(consumer, NULL);

    monitor_destroy(&monitor);

    return 0;
}