#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>

#define MAX_PROCESSES 64
#define MAX_CHILDREN  64
#define MAX_THREADS   32

//---------------------------------------------
// Process States
//---------------------------------------------
typedef enum {
    RUNNING,
    WAITING,
    ZOMBIE,
    REAPED
} ProcessState;

//---------------------------------------------
// PCB Structure
//---------------------------------------------
typedef struct {
    int pid;
    int ppid;
    ProcessState state;
    int exit_status;

    int children[MAX_CHILDREN];
    int child_count;

    pthread_cond_t condition;
} PCB;

//---------------------------------------------
// Global Process Table
//---------------------------------------------
PCB process_table[MAX_PROCESSES];

int process_count = 0;
int next_pid      = 1;

pthread_mutex_t table_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t print_mutex = PTHREAD_MUTEX_INITIALIZER;

//---------------------------------------------
// Monitor notification: a simple linked-list queue
//---------------------------------------------
typedef struct MsgNode {
    char message[200];
    struct MsgNode *next;
} MsgNode;

MsgNode *msg_queue_head = NULL;
MsgNode *msg_queue_tail = NULL;

pthread_cond_t  monitor_condition = PTHREAD_COND_INITIALIZER;
pthread_mutex_t monitor_mutex     = PTHREAD_MUTEX_INITIALIZER;

FILE *snapshot_file;

//---------------------------------------------
// Helper Functions
//---------------------------------------------
const char* state_to_string(ProcessState state)
{
    switch (state) {
        case RUNNING: return "RUNNING";
        case WAITING: return "WAITING";
        case ZOMBIE:  return "ZOMBIE";
        case REAPED:  return "REAPED";
        default:      return "UNKNOWN";
    }
}

PCB* find_process(int pid)
{
    for (int i = 0; i < process_count; i++)
        if (process_table[i].pid == pid)
            return &process_table[i];
    return NULL;
}

void notify_monitor(const char *message)
{
    MsgNode *node = malloc(sizeof(MsgNode));
    strncpy(node->message, message, sizeof(node->message) - 1);
    node->message[sizeof(node->message) - 1] = '\0';
    node->next = NULL;

    pthread_mutex_lock(&monitor_mutex);
    if (msg_queue_tail == NULL) {
        msg_queue_head = msg_queue_tail = node;
    } else {
        msg_queue_tail->next = node;
        msg_queue_tail = node;
    }
    pthread_cond_signal(&monitor_condition);
    pthread_mutex_unlock(&monitor_mutex);
}

//---------------------------------------------
// Print Process Table
// Called ONLY by the monitor thread and pm_ps.
// Uses print_mutex so concurrent ps calls
// (if ever invoked) are serialised.
//---------------------------------------------
void print_process_table(const char *message)
{
    pthread_mutex_lock(&print_mutex);

    fprintf(snapshot_file, "\n%s\n", message);
    fprintf(snapshot_file, "PID   PPID   STATE     EXIT_STATUS\n");
    fprintf(snapshot_file, "----------------------------------------------\n");

    pthread_mutex_lock(&table_mutex);
    for (int i = 0; i < process_count; i++)
    {
        PCB *p = &process_table[i];

        /* Do not show REAPED / TERMINATED processes */
        if (p->state == REAPED)
            continue;

        fprintf(snapshot_file, "%d     %d     %s     ",
                p->pid, p->ppid, state_to_string(p->state));

        if (p->state == ZOMBIE)
            fprintf(snapshot_file, "%d\n", p->exit_status);
        else
            fprintf(snapshot_file, "-\n");
    }
    pthread_mutex_unlock(&table_mutex);

    fflush(snapshot_file);

    pthread_mutex_unlock(&print_mutex);
}

//---------------------------------------------
// Process Manager Functions
//---------------------------------------------

void pm_fork(int parent_pid, int thread_id)
{
    pthread_mutex_lock(&table_mutex);

    if (process_count >= MAX_PROCESSES) {
        pthread_mutex_unlock(&table_mutex);
        return;
    }

    PCB *parent = find_process(parent_pid);
    if (parent == NULL) {
        pthread_mutex_unlock(&table_mutex);
        return;
    }

    PCB *child         = &process_table[process_count];
    child->pid         = next_pid++;
    child->ppid        = parent_pid;
    child->state       = RUNNING;
    child->exit_status = -1;
    child->child_count = 0;
    pthread_cond_init(&child->condition, NULL);

    parent->children[parent->child_count++] = child->pid;
    process_count++;

    char message[200];
    snprintf(message, sizeof(message),
             "Thread %d calls fork %d", thread_id, parent_pid);

    pthread_mutex_unlock(&table_mutex);

    notify_monitor(message);
}

void pm_exit(int pid, int status, int thread_id)
{
    pthread_mutex_lock(&table_mutex);

    PCB *p = find_process(pid);
    if (p == NULL) {
        pthread_mutex_unlock(&table_mutex);
        return;
    }

    p->state       = ZOMBIE;
    p->exit_status = status;

    PCB *parent = find_process(p->ppid);
    if (parent != NULL)
        pthread_cond_broadcast(&parent->condition);

    char message[200];
    snprintf(message, sizeof(message),
             "Thread %d calls exit %d %d", thread_id, pid, status);

    pthread_mutex_unlock(&table_mutex);

    notify_monitor(message);
}

void pm_wait(int parent_pid, int child_pid, int thread_id)
{
    pthread_mutex_lock(&table_mutex);

    PCB *parent = find_process(parent_pid);
    if (parent == NULL) {
        pthread_mutex_unlock(&table_mutex);
        return;
    }

    parent->state = WAITING;

    int found_index = -1;

    while (1)
    {
        for (int i = 0; i < parent->child_count; i++)
        {
            int cpid = parent->children[i];

            if (child_pid != -1 && cpid != child_pid)
                continue;

            PCB *child = find_process(cpid);

            if (child && child->state == ZOMBIE)
            {
                found_index = i;
                break;
            }
        }

        if (found_index != -1)
            break;

        pthread_cond_wait(&parent->condition, &table_mutex);
    }

    int zombie_pid = parent->children[found_index];

    /* Mark the zombie as REAPED before removing it */
    PCB *zombie_child = find_process(zombie_pid);
    if (zombie_child != NULL)
        zombie_child->state = REAPED;

    /* Remove from process table */
    for (int i = 0; i < process_count; i++)
    {
        if (process_table[i].pid == zombie_pid)
        {
            for (int j = i; j < process_count - 1; j++)
                process_table[j] = process_table[j + 1];
            process_count--;
            break;
        }
    }

    /* Remove from parent's children list */
    for (int i = found_index; i < parent->child_count - 1; i++)
        parent->children[i] = parent->children[i + 1];
    parent->child_count--;

    parent->state = RUNNING;

    char message[200];
    snprintf(message, sizeof(message),
             "Thread %d calls wait %d %d", thread_id, parent_pid, child_pid);

    pthread_mutex_unlock(&table_mutex);

    notify_monitor(message);
}

void pm_kill(int pid, int thread_id)
{
    pthread_mutex_lock(&table_mutex);

    PCB *p = find_process(pid);
    if (p != NULL)
    {
        p->state       = ZOMBIE;
        p->exit_status = -999;

        PCB *parent = find_process(p->ppid);
        if (parent != NULL)
            pthread_cond_broadcast(&parent->condition);
    }

    char message[200];
    snprintf(message, sizeof(message),
             "Thread %d calls kill %d", thread_id, pid);

    pthread_mutex_unlock(&table_mutex);

    notify_monitor(message);
}

void pm_ps(int thread_id)
{
    char message[200];
    snprintf(message, sizeof(message),
             "Thread %d calls ps", thread_id);

    /* pm_ps prints directly (it is one of the two permitted callers) */
    print_process_table(message);
}

//---------------------------------------------
// Script Interpreter
//---------------------------------------------
typedef struct {
    char filename[100];
    int  thread_id;
} ThreadInput;

void* worker_thread(void *arg)
{
    ThreadInput *input = (ThreadInput*) arg;

    FILE *file = fopen(input->filename, "r");
    if (file == NULL) return NULL;

    char command[100];

    while (fgets(command, sizeof(command), file))
    {
        if (strncmp(command, "fork", 4) == 0)
        {
            int ppid;
            sscanf(command, "fork %d", &ppid);
            pm_fork(ppid, input->thread_id);
        }
        else if (strncmp(command, "exit", 4) == 0)
        {
            int pid, status;
            sscanf(command, "exit %d %d", &pid, &status);
            pm_exit(pid, status, input->thread_id);
        }
        else if (strncmp(command, "wait", 4) == 0)
        {
            int ppid, cpid;
            sscanf(command, "wait %d %d", &ppid, &cpid);
            pm_wait(ppid, cpid, input->thread_id);
        }
        else if (strncmp(command, "kill", 4) == 0)
        {
            int pid;
            sscanf(command, "kill %d", &pid);
            pm_kill(pid, input->thread_id);
        }
        else if (strncmp(command, "sleep", 5) == 0)
        {
            int ms;
            sscanf(command, "sleep %d", &ms);
            usleep(ms * 1000);
        }
        else if (strncmp(command, "ps", 2) == 0)
        {
            pm_ps(input->thread_id);
        }
    }

    fclose(file);
    return NULL;
}

//---------------------------------------------
// Monitor Thread
// Sleeps until notified, then prints a snapshot.
//---------------------------------------------
void* monitor_thread(void *arg)
{
    (void) arg;

    while (1)
    {
        pthread_mutex_lock(&monitor_mutex);

        /* Sleep until a worker posts a message */
        while (msg_queue_head == NULL)
            pthread_cond_wait(&monitor_condition, &monitor_mutex);

        /* Dequeue one message */
        MsgNode *node  = msg_queue_head;
        msg_queue_head = node->next;
        if (msg_queue_head == NULL)
            msg_queue_tail = NULL;

        pthread_mutex_unlock(&monitor_mutex);

        /* Print outside every lock so we don't block workers */
        print_process_table(node->message);
        free(node);
    }

    return NULL;
}

//---------------------------------------------
// Main Function
//---------------------------------------------
int main(int argc, char *argv[])
{
    snapshot_file = fopen("snapshots.txt", "w");

    /* Initialise the init process (PID 1) */
    PCB *init         = &process_table[0];
    init->pid         = 1;
    init->ppid        = 0;
    init->state       = RUNNING;
    init->exit_status = -1;
    init->child_count = 0;
    pthread_cond_init(&init->condition, NULL);

    process_count = 1;
    next_pid      = 2;

    print_process_table("Initial Process Table");

    /* Start the monitor thread */
    pthread_t monitor;
    pthread_create(&monitor, NULL, monitor_thread, NULL);

    /* Start worker threads — one per script file */
    pthread_t   threads[MAX_THREADS];
    ThreadInput inputs[MAX_THREADS];

    int thread_count = argc - 1;

    for (int i = 0; i < thread_count; i++)
    {
        strncpy(inputs[i].filename, argv[i + 1], sizeof(inputs[i].filename) - 1);
        inputs[i].filename[sizeof(inputs[i].filename) - 1] = '\0';
        inputs[i].thread_id = i;
        pthread_create(&threads[i], NULL, worker_thread, &inputs[i]);
    }

    for (int i = 0; i < thread_count; i++)
        pthread_join(threads[i], NULL);

    /* Give the monitor a moment to flush any last pending snapshot */
    usleep(50000);

    fclose(snapshot_file);
    return 0;
}