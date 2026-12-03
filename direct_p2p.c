#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <signal.h>
#include <errno.h>
#define MAX_NODES 64
#define LINE      8192
#define CHAT_SIZE 2048
#define RELEASED  0
#define WANTED    1
#define HELD      2
struct ReceiverArgs { int id, fd; };
int  my_id = -1, my_port = 0, server_fd = -1;
int  peer_total = 0, peer_count = 0;
int  peer_fd[MAX_NODES], connected[MAX_NODES], peer_port[MAX_NODES];
char peer_ip[MAX_NODES][64];
int  listener_ready = 0, failed = 0, shutting_down = 0;
long clock_value = 0, req_timestamp = 0, entry_timestamp = 0, exit_timestamp = 0;
/* Ricart-Agrawala */
int state = RELEASED, replies = 0, replied[MAX_NODES], deferred[MAX_NODES];
pthread_mutex_t lock      = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t send_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t  cond      = PTHREAD_COND_INITIALIZER;
void fail_node(void);
void remove_peer(int, int);
int  send_peer(int, const char *);
void send_reply(int);
int  register_peer(int, int);                                                
int parse_integer(const char *s, int *v)
{
    char x;
    return (s && v && sscanf(s, " %d %c", v, &x) == 1) ? 0 : -1;
}
int send_all(int fd, const char *s)
{
    size_t len = strlen(s), sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, s + sent, len - sent, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}
int read_line(int fd, char *buf, size_t size)
{
    size_t used = 0;
    if (!buf || size < 2) return -1;
    while (used + 1 < size) {
        char c;
        ssize_t n = recv(fd, &c, 1, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        if (c == '\n') break;
        if (c != '\r') buf[used++] = c;
    }
    buf[used] = '\0';
    return (int)used;
}
/* Lamport logical clock*/
long clock_tick(void)
{
    long v;
    pthread_mutex_lock(&lock);
    v = ++clock_value;
    pthread_mutex_unlock(&lock);
    return v;
}
long clock_receive(long ts)
{
    long v;
    pthread_mutex_lock(&lock);
    if (ts > clock_value) clock_value = ts;
    v = ++clock_value;
    pthread_mutex_unlock(&lock);
    return v;
}
/* Peer management */
void fail_node(void)
{
    if (!shutting_down) failed = 1;
    pthread_cond_broadcast(&cond);
}
void remove_peer(int id, int fd)
{
    int cfd = -1;
    if (id >= 0 && id < MAX_NODES && connected[id] && peer_fd[id] == fd) {
        cfd = peer_fd[id];
        peer_fd[id] = -1;
        connected[id] = 0;
        if (peer_count > 0) peer_count--;
        if (!shutting_down) failed = 1;
        pthread_cond_broadcast(&cond);
    }
    if (cfd >= 0) close(cfd);
}
int send_peer(int id, const char *msg)
{
    if (id < 0 || id >= peer_total || id == my_id) return -1;
    int fd = connected[id] ? peer_fd[id] : -1;
    int r  = (fd < 0) ? -1 : send_all(fd, msg);
    if (r < 0) fail_node();
    return r;
}
/* Chat */
void broadcast_chat(const char *text)
{
    char msg[LINE];
    /* Increase Lamport clock for sending event */
    long ts = clock_tick();
    /* Include timestamp and sender ID in message */
    snprintf(msg, sizeof(msg), "CHAT %ld %d %s\n",
             ts, my_id, text);
    printf("\n[LAMPORT] Node %d sent CHAT message.\n", my_id);
    printf("[LAMPORT] Send timestamp = %ld\n", ts);
    for (int i = 0; i < peer_total; i++) {
        if (i != my_id && send_peer(i, msg) < 0)
            printf("Could not send message to Node %d.\n", i);
    }
}
void chat_mode(void)
{
    char text[CHAT_SIZE];
    printf("\nChat mode enabled. Type /exit to return.\n");
    while (1) {
        printf("[Node %d Chat] ", my_id);
        fflush(stdout);
        if (!fgets(text, sizeof(text), stdin)) break;
        text[strcspn(text, "\n")] = '\0';
        if (strcmp(text, "/exit") == 0) break;
        if (text[0]) broadcast_chat(text);
    }
}
/* Ricart-Agrawala reply */
void send_reply(int id)
{
    char msg[128];
    long ts = clock_tick();
    snprintf(msg, sizeof(msg), "REPLY %ld %d\n", ts, my_id);
    printf("[LAMPORT] Node %d generated REPLY at clock %ld\n", my_id, ts);
    if (send_peer(id, msg) < 0)
        printf("Could not send REPLY to Node %d.\n", id);
}
/* Message processing */
void process_message(int peer, char *line)
{
    char type[20];
    int sender = -1, reply_now = 0;
    long ts;
    /* Handle CHAT messages with Lamport timestamps */
    if (strncmp(line, "CHAT ", 5) == 0) {
        int off = 0;
        if (sscanf(line, "CHAT %ld %d %n", &ts, &sender, &off) == 2 &&
            sender == peer && sender >= 0 && sender < peer_total) {
            long updated = clock_receive(ts);
            printf("\n[LAMPORT] Node %d received CHAT from Node %d.\n",
                   my_id, sender);
            printf("[LAMPORT] Received timestamp = %ld\n", ts);
            printf("[LAMPORT] Updated clock = %ld\n", updated);
            printf("[Node %d] Message from Node %d: %s\n",
                   my_id, sender, line + off);
        }
        return;
    }
    /* Handle REQUEST and REPLY messages */
    if (sscanf(line, "%19s %ld %d", type, &ts, &sender) != 3)
        return;
    if (sender != peer || sender < 0 || sender >= peer_total)
        return;
    long updated = clock_receive(ts);
    printf("[LAMPORT] Node %d received %s from Node %d.\n",
           my_id, type, sender);
    printf("[LAMPORT] Updated clock = %ld\n", updated);
    pthread_mutex_lock(&lock);
    if (strcmp(type, "REQUEST") == 0) {
        int higher = (ts < req_timestamp) ||
                     (ts == req_timestamp && sender < my_id);
        if (state == RELEASED || (state == WANTED && higher)) {
            reply_now = 1;
        } else {
            deferred[sender] = 1;
            printf("[DEFERRED] Node %d deferred Node %d.\n",
                   my_id, sender);
        }
    } else if (strcmp(type, "REPLY") == 0 &&
               state == WANTED && !replied[sender]) {
        replied[sender] = 1;
        replies++;
        printf("[REPLY] Received from Node %d (%d/%d)\n",
               sender, replies, peer_total - 1);
        pthread_cond_broadcast(&cond);
    }
    pthread_mutex_unlock(&lock);
    if (reply_now) {
        printf("[REPLY] Node %d -> Node %d\n", my_id, sender);
        send_reply(sender);
    }
}
/* Receiver thread */
void *receiver(void *arg)
{
    struct ReceiverArgs *a = arg;
    int peer = a->id, fd = a->fd;
    char line[LINE];
    free(a);
    while (read_line(fd, line, sizeof(line)) >= 0)
        process_message(peer, line);
    
    int stop = shutting_down;
    
    if (!stop)
        printf("\n[Node %d] Lost connection to Node %d.\n", my_id, peer);
    remove_peer(peer, fd);
    return NULL;
}
/* Register a peer */
int register_peer(int id, int fd)
{
    struct ReceiverArgs *a = malloc(sizeof(*a));
    pthread_t tid;
    if (!a || id < 0 || id >= MAX_NODES || id == my_id) {
        free(a); return -1;
    }
    a->id = id; a->fd = fd;
    if (connected[id] || failed || shutting_down) {
         free(a); return -1;
    }
    peer_fd[id] = fd; connected[id] = 1; peer_count++;
    if (pthread_create(&tid, NULL, receiver, a) != 0) {
        peer_fd[id] = -1; connected[id] = 0; peer_count--;
        free(a); return -1;
    }
    pthread_detach(tid);
    pthread_cond_broadcast(&cond);
    printf("[Node %d] Connected to Node %d.\n", my_id, id);
    return 0;
}
/* Listener thread: accepts direct connections from lower-ID peers. */
void *listener()
{
    struct sockaddr_in a;
    int opt = 1;
    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        perror("socket");
        fail_node();
        return NULL;
    }
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons((unsigned short)my_port);
    if (bind(server_fd, (struct sockaddr *)&a, sizeof(a)) < 0 ||
        listen(server_fd, MAX_NODES) < 0) {
        perror("bind/listen");
        fail_node();
        close(server_fd);
        server_fd = -1;
        return NULL;
    }
    listener_ready = 1;
    pthread_cond_broadcast(&cond);
    printf("Node %d listening on port %d.\n", my_id, my_port);
    while (1) {
        int fd = accept(server_fd, NULL, NULL);
        char line[LINE];
        int id;
        char extra;
        if (fd < 0) {
            if (errno == EINTR)
                continue;
            int stop = shutting_down;
            if (stop)
                break;
            perror("accept");
            continue;
        }
        /* Every incoming connection must begin with HELLO <peer_id>. */
        if (read_line(fd, line, sizeof(line)) < 0 ||
            sscanf(line, "HELLO %d %c", &id, &extra) != 1 ||
            id < 0 || id >= my_id || id >= peer_total) {
            close(fd);
            continue;
        }
        /* Lower-ID peers initiate; higher-ID peers accept. */
        if (register_peer(id, fd) < 0) {
            close(fd);
            continue;
        }
        if (send_all(fd, "OK\n") < 0) {
            remove_peer(id, fd);
            continue;
        }
        printf("Accepted direct connection from Node %d.\n", id);
    }
    return NULL;
}
/* Connect to a peer */
int connect_peer(int id)
{
    int fd; struct sockaddr_in a; char msg[128], ans[128];
    if (id <= my_id || id >= peer_total || peer_port[id] < 1)
        return -1;
    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_port   = htons((unsigned short)peer_port[id]);
    if (inet_pton(AF_INET, peer_ip[id], &a.sin_addr) != 1 ||
        connect(fd, (struct sockaddr *)&a, sizeof(a)) < 0) {
        close(fd); return -1;
    }
    snprintf(msg, sizeof(msg), "HELLO %d\n", my_id);
    if (send_all(fd, msg) < 0 || read_line(fd, ans, sizeof(ans)) < 0 ||
        strcmp(ans, "OK") != 0 || register_peer(id, fd) < 0) {
        close(fd); return -1;
    }
    return 0;
}
/* Connector thread*/
void *connect_peers()
{
    while (1) {
        int target = -1;
        if (failed || shutting_down) {  break; }
        for (int i = my_id + 1; i < peer_total; i++)
            if (!connected[i]) { target = i; break; }
        if (target < 0) { usleep(200000); continue; }
        if (connect_peer(target) < 0) usleep(300000);
    }
    return NULL;
}
/* Critical section */
int enter_cs(void)
{
    char msg[128]; long ts;
    pthread_mutex_lock(&lock);
    while (peer_count < peer_total - 1 && !failed)
        pthread_cond_wait(&cond, &lock);
    if (failed) { pthread_mutex_unlock(&lock); return -1; }
    if (state != RELEASED) {
        printf("Node is already requesting or holding the CS.\n");
        pthread_mutex_unlock(&lock); return -1;
    }
    state = WANTED;
    ts = ++clock_value;
    req_timestamp = ts;
    replies = 0;
    memset(replied, 0, sizeof(replied));
    pthread_mutex_unlock(&lock);
    printf("\n[REQUEST] Node %d timestamp = %ld\n", my_id, ts);
    printf("[LAMPORT] Clock after REQUEST = %ld\n", ts);
    snprintf(msg, sizeof(msg), "REQUEST %ld %d\n", ts, my_id);
    for (int i = 0; i < peer_total; i++) {
        if (i == my_id) continue;
        if (send_peer(i, msg) < 0) {
            pthread_mutex_lock(&lock); state = RELEASED; pthread_mutex_unlock(&lock);
            return -1;
        }
    }
    pthread_mutex_lock(&lock);
    while (replies < peer_total - 1 && !failed)
        pthread_cond_wait(&cond, &lock);
    if (failed) { state = RELEASED; pthread_mutex_unlock(&lock); return -1; }
    entry_timestamp = ++clock_value;
    state = HELD;
    pthread_mutex_unlock(&lock);
    printf("\n[CRITICAL SECTION ENTRY]\n");
    printf("All %d REPLY messages received.\n", peer_total - 1);
    printf("Node %d entered the critical section.\n", my_id);
    printf("Entry timestamp = %ld\n", entry_timestamp);
    return 0;
}
void release_cs(void)
{
    int pending[MAX_NODES], count = 0;
    pthread_mutex_lock(&lock);
    if (state != HELD) {
        pthread_mutex_unlock(&lock);
        printf("Node is not holding the critical section.\n");
        return;
    }
    exit_timestamp = ++clock_value;
    state = RELEASED;
    for (int i = 0; i < peer_total; i++)
        if (deferred[i]) { pending[count++] = i; deferred[i] = 0; }
    pthread_mutex_unlock(&lock);
    printf("\n[CRITICAL SECTION EXIT]\n");
    printf("Node %d left the critical section.\n", my_id);
    printf("Entry timestamp = %ld\n", entry_timestamp);
    printf("Exit timestamp = %ld\n", exit_timestamp);
    for (int i = 0; i < count; i++) {
        printf("[DEFERRED REPLY] Node %d -> Node %d\n", my_id, pending[i]);
        send_reply(pending[i]);
    }
    printf("Deferred replies sent: %d\n", count);
}
/* Shared resource / status / shutdown*/
void use_resource(void)
{
    char text[1024]; FILE *f;
    printf("Enter text to append to shared_resource.txt: ");
    fflush(stdout);
    if (!fgets(text, sizeof(text), stdin)) return;
    text[strcspn(text, "\n")] = '\0';
    f = fopen("shared_resource.txt", "a");
    if (!f) { perror("shared_resource.txt"); return; }
    fprintf(f, "Node %d: %s\n", my_id, text);
    fclose(f);
    printf("Written to shared_resource.txt.\n");
}
void show_status(void)
{
    pthread_mutex_lock(&lock);
    printf("\n========== NODE STATUS ==========\n");
    printf("Node ID: %d\nTotal nodes: %d\nConnected peers: %d\n",
           my_id, peer_total, peer_count);
    printf("Lamport clock: %ld\nRequest timestamp: %ld\n"
           "Entry timestamp: %ld\nExit timestamp: %ld\n",
           clock_value, req_timestamp, entry_timestamp, exit_timestamp);
    printf("State: %s\n",
           state == RELEASED ? "RELEASED" : state == WANTED ? "WANTED" : "HELD");
    printf("Replies received: %d\n=================================\n", replies);
    pthread_mutex_unlock(&lock);
}
void shutdown_node(void)
{
    shutting_down = 1;
    pthread_cond_broadcast(&cond);
    for (int i = 0; i < MAX_NODES; i++) {
        if (connected[i] && peer_fd[i] >= 0) {
            shutdown(peer_fd[i], SHUT_RDWR);
            close(peer_fd[i]);
            peer_fd[i] = -1; connected[i] = 0;
        }
    }
    peer_count = 0;
    if (server_fd >= 0) {
        shutdown(server_fd, SHUT_RDWR);
        close(server_fd);
        server_fd = -1;
    }
}
int main(int argc, char **argv)
{
    pthread_t listener_thread, connector_thread;
    char command[LINE];
    int configured[MAX_NODES] = {0};
    int peer_entries;
    signal(SIGPIPE, SIG_IGN);
    for (int i = 0; i < MAX_NODES; i++)
        peer_fd[i] = -1;
    if (argc < 3 || (argc - 3) % 3 != 0) {
        fprintf(stderr,
                "Usage: %s <my_id> <my_port> "
                "<peer_id> <peer_ip> <peer_port> [peer_id peer_ip peer_port ...]\n",
                argv[0]);
        fprintf(stderr,
                "Example: %s 0 5000 1 127.0.0.1 5001\n", argv[0]);
        return 1;
    }
    if (parse_integer(argv[1], &my_id) < 0 ||
        my_id < 0 || my_id >= MAX_NODES) {
        fprintf(stderr, "Invalid node ID.\n");
        return 1;
    }
    if (parse_integer(argv[2], &my_port) < 0 ||
        my_port < 1 || my_port > 65535) {
        fprintf(stderr, "Invalid local port.\n");
        return 1;
    }
    peer_entries = (argc - 3) / 3;
    peer_total = peer_entries + 1;
    if (peer_total < 2 || peer_total > MAX_NODES || my_id >= peer_total) {
        fprintf(stderr, "Invalid number of peers or node ID.\n");
        return 1;
    }
    /* Save this node's own port and validate every other peer. */
    peer_port[my_id] = my_port;
    strcpy(peer_ip[my_id], "127.0.0.1");
    configured[my_id] = 1;
    for (int arg = 3; arg < argc; arg += 3) {
        int id, port;
        struct in_addr address;
        const char *ip = argv[arg + 1];
        if (parse_integer(argv[arg], &id) < 0 ||
            parse_integer(argv[arg + 2], &port) < 0 ||
            id < 0 || id >= peer_total || id == my_id ||
            port < 1 || port > 65535 || configured[id] ||
            inet_pton(AF_INET, ip, &address) != 1) {
            fprintf(stderr, "Invalid or duplicate peer entry near argument %d.\n", arg);
            return 1;
        }
        configured[id] = 1;
        peer_port[id] = port;
        snprintf(peer_ip[id], sizeof(peer_ip[id]), "%s", ip);
    }
    /* Require one address entry for every other node ID. */
    for (int i = 0; i < peer_total; i++) {
        if (!configured[i]) {
            fprintf(stderr, "Missing address for Node %d.\n", i);
            return 1;
        }
    }
    printf("Starting Node %d of %d total nodes.\n", my_id, peer_total);
    printf("Direct peer-to-peer mode: no introducer.\n");
    /* Every peer starts a listener so other peers can connect to it. */
    if (pthread_create(&listener_thread, NULL, listener, NULL) != 0) {
        perror("listener thread");
        return 1;
    }
    pthread_detach(listener_thread);
    pthread_mutex_lock(&lock);
    while (!listener_ready && !failed)
        pthread_cond_wait(&cond, &lock);
    pthread_mutex_unlock(&lock);
    if (failed) {
        fprintf(stderr, "Could not start the listening socket.\n");
        return 1;
    }
    /* Each node connects only to nodes with a higher ID. Lower-ID nodes initiate; higher-ID nodes accept. This creates exactly one TCP connection per peer pair. */
    if (pthread_create(&connector_thread, NULL, connect_peers, NULL) != 0) {
        perror("connector thread");
        shutdown_node();
        return 1;
    }
    pthread_detach(connector_thread);
    printf("Node %d is running and attempting direct connections.\n", my_id);
    printf("Wait until all %d peer connection(s) are established before using cs.\n",
           peer_total - 1);
    printf("\nCOMMANDS:\n"
           "  msg    - Start chat mode\n"
           "  cs     - Request and use critical section\n"
           "  status - Display node information\n"
           "  quit   - Exit\n");
    while (1) {
        printf("\nNode %d> ", my_id);
        fflush(stdout);
        if (!fgets(command, sizeof(command), stdin))
            break;
        command[strcspn(command, "\n")] = '\0';
        if (strcmp(command, "msg") == 0) {
            chat_mode();
        } else if (strcmp(command, "cs") == 0) {
            if (enter_cs() == 0) {
                use_resource();
                release_cs();
            } else {
                printf("Could not enter critical section. Check peer connections.\n");
            }
        } else if (strcmp(command, "status") == 0) {
            show_status();
        } else if (strcmp(command, "quit") == 0) {
            break;
        } else {
            printf("Use msg, cs, status, or quit.\n");
        }
    }
    printf("Node %d shutting down.\n", my_id);
    shutdown_node();
    return 0;
}
