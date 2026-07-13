#include "cJSON.h"
#include <errno.h>
#include <libwebsockets.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#define QUEUESIZE 100

// Macro for checking memory allocations.
#define MALLOC_CHECK(ptr)                                                      \
  do {                                                                         \
    if (!(ptr)) {                                                              \
      fprintf(stderr, "Fatal: Memory allocation failed at %s:%d\n", __FILE__,  \
              __LINE__);                                                       \
      exit(EXIT_FAILURE);                                                      \
    }                                                                          \
  } while (0)

// Macro for checking pthread return codes. 
#define PTHREAD_CHECK(call, what)                                         \
  do {                                                                    \
    int rc__ = (call);                                                    \
    if (rc__ != 0) {                                                      \
      fprintf(stderr, "Fatal: %s failed at %s:%d: %s\n", what, __FILE__,  \
              __LINE__, strerror(rc__));                                  \
      exit(EXIT_FAILURE);                                                 \
    }                                                                     \
  } while (0)

typedef struct {
  char *buf[QUEUESIZE];
  unsigned int head, tail;
  bool full, empty;
  pthread_mutex_t *mut;
  pthread_cond_t *notFull, *notEmpty;
} queue;

// Event counters incremented by consumer_thread and sampled/reset by
// monitor_thread. Access is serialized via counters_mut to prevent
// race conditions and lost updates.
unsigned int count_commit = 0;
unsigned int count_identity = 0;
unsigned int count_account = 0;
unsigned int count_info = 0;
pthread_mutex_t counters_mut = PTHREAD_MUTEX_INITIALIZER;

// 0: Disconnected - 1: Connecting... - 2: Connected
atomic_int network_state = 0;

// Set to 0 by the SIGINT/SIGTERM handler. All thread loops check this flag
// instead of running unconditionally on while(1), allowing a clean shutdown.
volatile sig_atomic_t running = 1;

queue *fifo;

void *producer_thread(void *arg);
void *consumer_thread(void *arg);
void *monitor_thread(void *arg);
queue *queueInit();
void queueDelete(queue *q);
void queueAdd(queue *q, char *in);
void queueDel(queue *q, char **out);
static int ws_callback(struct lws *wsi, enum lws_callback_reasons reason,
                       void *user, void *in, size_t len);
double get_cpu_usage();
static void handle_shutdown_signal();

int main() {
  pthread_t prod_tid, cons_tid, mon_tid;
  printf("[SYSTEM] Telemetry system initializing. Starting threads...\n");

  // Register the same handler for both SIGINT (Ctrl+C) and SIGTERM (the
  // signal used by `kill <pid>`).
  signal(SIGINT, handle_shutdown_signal);
  signal(SIGTERM, handle_shutdown_signal);

  fifo = queueInit();

  PTHREAD_CHECK(pthread_create(&prod_tid, NULL, producer_thread, NULL),
                "pthread_create(producer)");
  PTHREAD_CHECK(pthread_create(&cons_tid, NULL, consumer_thread, NULL),
                "pthread_create(consumer)");
  PTHREAD_CHECK(pthread_create(&mon_tid, NULL, monitor_thread, NULL),
                "pthread_create(monitor)");

  PTHREAD_CHECK(pthread_join(prod_tid, NULL), "pthread_join(producer)");
  PTHREAD_CHECK(pthread_join(cons_tid, NULL), "pthread_join(consumer)");
  PTHREAD_CHECK(pthread_join(mon_tid, NULL), "pthread_join(monitor)");

  // Reached only after all three threads have noticed `running == 0` and
  // returned.
  queueDelete(fifo);
  printf("[SYSTEM] Shutdown complete.\n");

  return 0;
}

// Signal handler for SIGINT/SIGTERM. It does nothing more than
// flip the flag that the thread loops poll.
static void handle_shutdown_signal() {
  running = 0;
}

// Event-driven callback called by libwebsockets on every network event.
// Handles connection lifecycle and incoming message buffering into the queue.
static int ws_callback(struct lws *wsi, enum lws_callback_reasons reason,
                       void *user, void *in, size_t len) {
  // Suppress compiler warnings.
  (void)wsi;
  (void)user;

  // Reason for the occurred callback.
  switch (reason) {
    case LWS_CALLBACK_CLIENT_ESTABLISHED: {
      network_state = 2;
      printf("\n[NETWORK] Connection to Bluesky Firehose established "
             "successfully.\n");
      break;
    }
    case LWS_CALLBACK_CLIENT_RECEIVE: {
      // Allocate space in RAM for the JSON string in heap, and copy it.
      char *msg = malloc(len + 1);
      MALLOC_CHECK(msg);
      memcpy(msg, in, len);
      msg[len] = '\0';
      PTHREAD_CHECK(pthread_mutex_lock(fifo->mut), "mutex_lock(producer)");

      // Use while instead of if to guard against spurious wakeups.
      while (fifo->full && running) {
        pthread_cond_wait(fifo->notFull, fifo->mut);
      }

      if (!running) {
        // Shutdown requested while waiting for space in the queue: drop the message
        // and unwind cleanly instead of pushing into a queue that
        // consumer_thread may already be tearing down.
        PTHREAD_CHECK(pthread_mutex_unlock(fifo->mut), "mutex_unlock(producer)");
        free(msg);
        break;
      }

      queueAdd(fifo, msg);
      PTHREAD_CHECK(pthread_mutex_unlock(fifo->mut), "mutex_unlock(producer)");
      PTHREAD_CHECK(pthread_cond_signal(fifo->notEmpty), "cond_signal(notEmpty)");
      break;
    }
    case LWS_CALLBACK_CLIENT_CONNECTION_ERROR: {
      network_state = 0;
      printf("\n[NETWORK] Connection error: %s\n",
             in ? (char *)in : "unknown error");
      break;
    }
    case LWS_CALLBACK_CLIENT_CLOSED: {
      network_state = 0;
      printf("\n[NETWORK] Connection terminated by Bluesky server.\n");
      break;
    }
    default:
      break;
  }
  return 0;
}

// LWS protocol configuration: Binds "bsky-protocol" to the ws_callback event
// handler and establishes a maximum receive buffer size of 64KB (65536 bytes).
static struct lws_protocols protocols[] = {
    {"bsky-protocol", ws_callback, 0, 65536, 0, NULL, 0},
    {NULL, NULL, 0, 0, 0, NULL, 0}};

// Initializes lws connection with Firehose of Bluesky, and every 50ms checks
// for traffic, and calls the lws callback function.
void *producer_thread(void *arg) {
  // Suppress compiler warnings.
  (void)arg;

  struct lws_context_creation_info info;
  struct lws_client_connect_info ccinfo;
  struct lws_context *context;

  // Initialize context creation info structure to zero to avoid garbage values.
  memset(&info, 0, sizeof(info));

  // This is a client connection.
  info.port = CONTEXT_PORT_NO_LISTEN;

  // Bind our protocol and callback array.
  info.protocols = protocols;

  // Initialize SSL.
  info.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT;

  // Create the Libwebsockets management context.
  context = lws_create_context(&info);
  if (!context) {
    fprintf(stderr, "Fatal: failed creating LWS context\n");
    exit(1);
  }

  // Initialize client connection details structure.
  memset(&ccinfo, 0, sizeof(ccinfo));
  ccinfo.context = context;

  // Bluesky Jetstream public endpoint.
  ccinfo.address = "jetstream1.us-east.bsky.network";

  // Standard WSS port
  ccinfo.port = 443;

  // Target specific stream subset.
  ccinfo.path = "/subscribe?wantedCollections=app.bsky.feed.post";

  ccinfo.host = ccinfo.address;
  ccinfo.origin = ccinfo.address;
  ccinfo.ssl_connection = LCCSCF_USE_SSL | LCCSCF_ALLOW_SELFSIGNED |
                          LCCSCF_SKIP_SERVER_CERT_HOSTNAME_CHECK;
  ccinfo.local_protocol_name = protocols[0].name;
  ccinfo.protocol = NULL;

  struct lws *wsi;

  while (running) {
    if (network_state == 0) {
      // Rate limit reconnection attempts to avoid spamming the host.
      // Broken into 1s slices so a shutdown request during the wait is
      // noticed within ~1s instead of blocking for the full 3s.
      for (int i = 0; i < 3 && running; i++) {
        sleep(1);
      }
      if (!running) break;

      // Transition to State 1: Connecting.
      network_state = 1;

      wsi = lws_client_connect_via_info(&ccinfo);
      if (!wsi) {
        network_state = 0;
      }
    }

    // Poll the network socket for 50 milliseconds.
    // Triggers ws_callback upon event.
    lws_service(context, 50);
  }

  // Reached now on clean shutdown: release libwebsockets' internal
  // resources (open sockets, SSL context, etc.) before the thread exits.
  lws_context_destroy(context);

  // Wake up a consumer that might be blocked waiting for a message that
  // will now never arrive, so it can notice `running == 0` and exit too.
  PTHREAD_CHECK(pthread_cond_signal(fifo->notEmpty), "cond_signal(shutdown)");
  return NULL;
}

void *consumer_thread(void *arg) {
  // Suppress compiler warnings.
  (void)arg;
  
  char *msg;

  while (running) {
    PTHREAD_CHECK(pthread_mutex_lock(fifo->mut), "mutex_lock(consumer)");

    // Use while instead of if to guard against spurious wakeups.
    while (fifo->empty && running) {
      pthread_cond_wait(fifo->notEmpty, fifo->mut);
    }

    if (!running && fifo->empty) {
      PTHREAD_CHECK(pthread_mutex_unlock(fifo->mut), "mutex_unlock(consumer)");
      break;
    }

    queueDel(fifo, &msg);
    PTHREAD_CHECK(pthread_mutex_unlock(fifo->mut), "mutex_unlock(consumer)");
    PTHREAD_CHECK(pthread_cond_signal(fifo->notFull), "cond_signal(notFull)");

    // JSON parsing on the received string.
    cJSON *json = cJSON_Parse(msg);

    if (json == NULL) {
      free(msg);
      continue;
    }

    // Select the wanted event and increase the right counter.
    cJSON *kind = cJSON_GetObjectItemCaseSensitive(json, "kind");

    if (cJSON_IsString(kind) && (kind->valuestring != NULL)) {
      PTHREAD_CHECK(pthread_mutex_lock(&counters_mut), "mutex_lock(counters)");

      if (strcmp(kind->valuestring, "commit") == 0) {
        count_commit++;
      } else if (strcmp(kind->valuestring, "identity") == 0) {
        count_identity++;
      } else if (strcmp(kind->valuestring, "account") == 0) {
        count_account++;
      } else {
        count_info++;
      }

      PTHREAD_CHECK(pthread_mutex_unlock(&counters_mut), "mutex_unlock(counters)");
    }
    cJSON_Delete(json);
    free(msg);
  }
  return NULL;
}

void *monitor_thread(void *arg) {
  (void)arg;
  struct timespec ts;
  struct timespec now;

  clock_gettime(CLOCK_REALTIME, &ts);

  while (running) {
    ts.tv_sec += 1;

    // TIMER_ABSTIME ensures the period is exactly 1 second regardless
    // of how long the loop body takes, preventing clock drift.
    clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &ts, NULL);

    if (!running) break;

    // To "now" timespec object, is captured the real time that the
    // monitor_thread wakes up from sleep. This might differ from "ts"
    // object, because of the OS scheduler.
    clock_gettime(CLOCK_REALTIME, &now);

    // Skip logging if the connection is down and all counters are zero,
    // to avoid polluting the dataset with empty entries.
    PTHREAD_CHECK(pthread_mutex_lock(&counters_mut), "mutex_lock(monitor)");
    if (network_state != 2 && count_commit == 0 && count_identity == 0 &&
        count_account == 0 && count_info == 0) {
      PTHREAD_CHECK(pthread_mutex_unlock(&counters_mut), "mutex_unlock(monitor)");
      printf("TS: %ld | [NETWORK] Waiting for connection...\n",
             (long)now.tv_sec);
      continue;
    }
    unsigned int c_commit = count_commit;
    unsigned int c_identity = count_identity;
    unsigned int c_account = count_account;
    unsigned int c_info = count_info;
    count_commit = 0;
    count_identity = 0;
    count_account = 0;
    count_info = 0;
    PTHREAD_CHECK(pthread_mutex_unlock(&counters_mut), "mutex_unlock(monitor)");

    // Calculate the fullness of the queue
    PTHREAD_CHECK(pthread_mutex_lock(fifo->mut), "mutex_lock(monitor_queue)");
    unsigned int elements = 0;
    if (fifo->full) {
      elements = QUEUESIZE;
    } else if (fifo->tail >= fifo->head) {
      elements = fifo->tail - fifo->head;
    } else {
      elements = QUEUESIZE - fifo->head + fifo->tail;
    }
    double occupancy = ((double)elements / QUEUESIZE) * 100.0;
    PTHREAD_CHECK(pthread_mutex_unlock(fifo->mut), "mutex_unlock(monitor_queue)");

    // Get the CPU usage.
    double cpu_pct = get_cpu_usage();

    // Print data on terminal.
    printf("TS: %ld | CPU: %05.2f%% | C: %u, I: %u, A: %u, Err: %u | Buf: "
           "%.2f%%\n",
           (long)now.tv_sec, cpu_pct, c_commit, c_identity, c_account, c_info,
           occupancy);

    // Save the data in log file "metrics_log.txt".
    FILE *log = fopen("metrics_log.txt", "a");
    if (log) {
      fprintf(log, "%ld,%09ld,%u,%u,%u,%u,%.2f,%.2f\n", (long)now.tv_sec,
              (long)now.tv_nsec, c_commit, c_identity, c_account, c_info,
              occupancy, cpu_pct);
      fclose(log);
    } else {
      fprintf(stderr, "Error, could not open 'metrics_log.txt' for write.\n");
    }
  }
  return NULL;
}

// Adds a message pointer to the tail of the circular buffer.
void queueAdd(queue *q, char *in) {
  q->buf[q->tail] = in;
  q->tail++;
  if (q->tail == QUEUESIZE) {
    q->tail = 0;
  }
  if (q->tail == q->head) {
    q->full = 1;
  }
  q->empty = 0;
}

// Removes and returns the message pointer at the head of the circular buffer.
void queueDel(queue *q, char **out) {
  *out = q->buf[q->head];
  q->head++;
  if (q->head == QUEUESIZE) {
    q->head = 0;
  }
  if (q->head == q->tail) {
    q->empty = 1;
  }
  q->full = 0;
}

// Initializes the queue that we store the JSON strings that are captured for
// Firehose.
queue *queueInit() {
  queue *q;
  q = (queue *)malloc(sizeof(queue));
  MALLOC_CHECK(q);
  q->empty = 1;
  q->full = 0;
  q->head = 0;
  q->tail = 0;
  q->mut = (pthread_mutex_t *)malloc(sizeof(pthread_mutex_t));
  MALLOC_CHECK(q->mut);
  pthread_mutex_init(q->mut, NULL);
  q->notFull = (pthread_cond_t *)malloc(sizeof(pthread_cond_t));
  MALLOC_CHECK(q->notFull);
  pthread_cond_init(q->notFull, NULL);
  q->notEmpty = (pthread_cond_t *)malloc(sizeof(pthread_cond_t));
  MALLOC_CHECK(q->notEmpty);
  pthread_cond_init(q->notEmpty, NULL);
  return q;
}

void queueDelete(queue *q) {
  pthread_mutex_destroy(q->mut);
  free(q->mut);
  pthread_cond_destroy(q->notFull);
  free(q->notFull);
  pthread_cond_destroy(q->notEmpty);
  free(q->notEmpty);
  free(q);
}

// Computes CPU utilization by reading jiffie counters from
// /proc/stat. Since the counters are monotonically increasing since boot,
// utilization is derived from the difference between two consecutive calls.
// Static variables retain state across calls. Not thread-safe — must be
// called from a single thread only.
double get_cpu_usage() {
  static unsigned long long prev_total = 0, prev_idle = 0;
  unsigned long long user, nice, system, idle, iowait, irq, softirq, steal;

  FILE *fp = fopen("/proc/stat", "r");
  if (!fp)
    return 0.0;

  char buffer[256];
  if (!fgets(buffer, sizeof(buffer), fp)) {
    fclose(fp);
    return 0.0;
  }
  fclose(fp);

  sscanf(buffer, "cpu %llu %llu %llu %llu %llu %llu %llu %llu", &user, &nice,
         &system, &idle, &iowait, &irq, &softirq, &steal);

  unsigned long long total =
      user + nice + system + idle + iowait + irq + softirq + steal;
  unsigned long long current_idle = idle + iowait;

  double usage = 0.0;
  if (prev_total != 0) {
    unsigned long long total_d = total - prev_total;
    unsigned long long idle_d = current_idle - prev_idle;
    usage = (100.0 * (double)(total_d - idle_d)) / (double)total_d;
  }

  prev_total = total;
  prev_idle = current_idle;

  return usage;
}