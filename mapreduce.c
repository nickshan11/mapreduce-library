#include "mapreduce.h"
#include "threadpool.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <pthread.h>
#include <unistd.h>
#include <sys/stat.h>

typedef struct KeyValue {
    char* key;
    char* value;
    struct KeyValue* next;
} KeyValue;

typedef struct Partition {
    KeyValue* head;
    pthread_mutex_t lock;
} Partition;

static Partition* partitions;
static unsigned int num_partitions;
static Mapper global_mapper;
static Reducer global_reducer;
static ThreadPool_t* thread_pool;

unsigned int MR_Partitioner(char* key, unsigned int num_partitions) {
    unsigned long hash = 5381;
    int c;
    while ((c = *key++)) {
        hash = ((hash << 5) + hash) + c;
    }
    return hash % num_partitions;
}

void MR_Emit(char* key, char* value) {
    unsigned int partition_idx = MR_Partitioner(key, num_partitions);
    Partition* partition = &partitions[partition_idx];

    // critical section to insert the key-value pair in sorted order
    pthread_mutex_lock(&partition->lock);
    KeyValue* new_kv = (KeyValue*)malloc(sizeof(KeyValue));
    new_kv->key = strdup(key);
    new_kv->value = strdup(value);
    new_kv->next = NULL;

    if (!partition->head || strcmp(key, partition->head->key) < 0) {
        new_kv->next = partition->head;
        partition->head = new_kv;
    } else {
        KeyValue* current = partition->head;
        while (current->next && strcmp(key, current->next->key) > 0) {
            current = current->next;
        }
        new_kv->next = current->next;
        current->next = new_kv;
    }

    pthread_mutex_unlock(&partition->lock);
}

char* MR_GetNext(char* key, unsigned int partition_idx) {
    Partition* partition = &partitions[partition_idx];

    // critical section to find and remove the next value for the key
    pthread_mutex_lock(&partition->lock);
    KeyValue* current = partition->head;
    if (current && strcmp(current->key, key) == 0) {
        char* value = current->value;
        partition->head = current->next;
        free(current->key);
        free(current);
        pthread_mutex_unlock(&partition->lock);
        return value;
    }
    pthread_mutex_unlock(&partition->lock);
    return NULL;
}

void MapWrapper(void* arg) {
    char* file_name = (char*)arg;
    global_mapper(file_name);
    free(file_name);
}

void ReduceWrapper(void* arg) {
    unsigned int partition_idx = *(unsigned int*)arg;
    free(arg);

    Partition* partition = &partitions[partition_idx];

    while (1) {
        // get current head
        pthread_mutex_lock(&partition->lock);
        KeyValue* head = partition->head;
        char* key_copy = head ? strdup(head->key) : NULL;
        pthread_mutex_unlock(&partition->lock);

        if (!key_copy) break; 
        global_reducer(key_copy, partition_idx);
        free(key_copy);
    }
}

typedef struct FileInfo {
    char* filename;
    off_t size;
} FileInfo;

int compare_file_sizes(const void* a, const void* b) {
    FileInfo* file_a = (FileInfo*)a;
    FileInfo* file_b = (FileInfo*)b;
    
    if (file_a->size < file_b->size) return -1;
    if (file_a->size > file_b->size) return 1;
    return 0;
}

void MR_Run(unsigned int file_count, char* file_names[],
            Mapper mapper, Reducer reducer,
            unsigned int num_workers, unsigned int num_parts) {

    global_mapper = mapper;
    global_reducer = reducer;
    num_partitions = num_parts;

    partitions = (Partition*)malloc(num_parts * sizeof(Partition));
    for (unsigned int i = 0; i < num_parts; i++) {
        partitions[i].head = NULL;
        pthread_mutex_init(&partitions[i].lock, NULL);
    }

    thread_pool = ThreadPool_create(num_workers);

    // SJF scheduling
    FileInfo* file_infos = (FileInfo*)malloc(file_count * sizeof(FileInfo));
    
    for (unsigned int i = 0; i < file_count; i++) {
        file_infos[i].filename = file_names[i];
        
        struct stat st;
        if (stat(file_names[i], &st) == 0) {
            file_infos[i].size = st.st_size;
        } else {
            file_infos[i].size = 0;
        }
    }
    qsort(file_infos, file_count, sizeof(FileInfo), compare_file_sizes);


    for (unsigned int i = 0; i < file_count; i++) {
        char* file_name = strdup(file_infos[i].filename);
        ThreadPool_add_job(thread_pool, MapWrapper, file_name);
    }
    
    free(file_infos);
    ThreadPool_check(thread_pool);
    // printf("Map phase completed.\n");
    // reduce
    for (unsigned int i = 0; i < num_parts; i++) {
        unsigned int* partition_idx = (unsigned int*)malloc(sizeof(unsigned int));
        *partition_idx = i;
        ThreadPool_add_job(thread_pool, ReduceWrapper, partition_idx);
    }

    ThreadPool_check(thread_pool);
    ThreadPool_destroy(thread_pool);

    for (unsigned int i = 0; i < num_parts; i++) {
        KeyValue* current = partitions[i].head;
        while (current) {
            KeyValue* next = current->next;
            free(current->key);
            free(current->value);
            free(current);
            current = next;
        }
        pthread_mutex_destroy(&partitions[i].lock);
    }
    free(partitions);
    // printf("Reduce phase completed.\n");

}