#include "threadpool.h"
#include <stdlib.h>
#include <stdio.h>
#include <pthread.h>
#include <stdbool.h>


void* Thread_run(void* arg) {
    ThreadPool_t* tp = (ThreadPool_t*)arg;
    while (true) {
        pthread_mutex_lock(&tp->lock);

        while (tp->jobs.size == 0 && !tp->stop) {
            pthread_cond_wait(&tp->cond, &tp->lock);
        }

        if (tp->stop && tp->jobs.size == 0 && tp->active == 0) {
            pthread_mutex_unlock(&tp->lock);
            break;
        }

        // Get next job
        ThreadPool_job_t* job = NULL;
        if (tp->jobs.head) {
            job = tp->jobs.head;
            tp->jobs.head = job->next;
            tp->jobs.size--;
            tp->active++;
        }

        pthread_mutex_unlock(&tp->lock);

        if (job) {
            job->func(job->arg);
            free(job);

            pthread_mutex_lock(&tp->lock);
            tp->active--; 
            
            if (tp->jobs.size == 0 && tp->active == 0) {
                pthread_cond_broadcast(&tp->cond);
            }
            pthread_mutex_unlock(&tp->lock);
        }
    }

    return NULL;
}

ThreadPool_t* ThreadPool_create(unsigned int num) {
    ThreadPool_t* tp = (ThreadPool_t*)malloc(sizeof(ThreadPool_t));
    if (!tp) return NULL;

    tp->threads = (pthread_t*)malloc(num * sizeof(pthread_t));
    if (!tp->threads) {
        free(tp);
        return NULL;
    }

    tp->jobs.size = 0;
    tp->jobs.head = NULL;
    tp->num_threads = num;
    tp->stop = false;
    tp->active = 0;

    pthread_mutex_init(&tp->lock, NULL);
    pthread_cond_init(&tp->cond, NULL);

    for (unsigned int i = 0; i < num; i++) {
        pthread_create(&tp->threads[i], NULL, Thread_run, tp);
    }

    return tp;
}

void ThreadPool_destroy(ThreadPool_t* tp) {
    pthread_mutex_lock(&tp->lock);
    tp->stop = true;
    pthread_cond_broadcast(&tp->cond);
    pthread_mutex_unlock(&tp->lock);

    for (unsigned int i = 0; i < tp->num_threads; i++) {
        pthread_join(tp->threads[i], NULL);
    }

    ThreadPool_job_t* job = tp->jobs.head;
    while (job) {
        ThreadPool_job_t* next = job->next;
        free(job);
        job = next;
    }

    free(tp->threads);
    pthread_mutex_destroy(&tp->lock);
    pthread_cond_destroy(&tp->cond);
    free(tp);
}

bool ThreadPool_add_job(ThreadPool_t* tp, thread_func_t func, void* arg) {
    ThreadPool_job_t* job = (ThreadPool_job_t*)malloc(sizeof(ThreadPool_job_t));
    if (!job) return false;

    job->func = func;
    job->arg = arg;
    job->next = NULL;

    pthread_mutex_lock(&tp->lock);

    if (!tp->jobs.head) {
        tp->jobs.head = job;
    } else {
        ThreadPool_job_t* current = tp->jobs.head;
        while (current->next) {
            current = current->next;
        }
        current->next = job;
    }
    tp->jobs.size++;

    pthread_cond_signal(&tp->cond);
    pthread_mutex_unlock(&tp->lock);

    return true;
}

void ThreadPool_check(ThreadPool_t* tp) {
    pthread_mutex_lock(&tp->lock);

    while (tp->jobs.size > 0 || tp->active > 0) {
        pthread_cond_wait(&tp->cond, &tp->lock);
    }

    pthread_mutex_unlock(&tp->lock);
}