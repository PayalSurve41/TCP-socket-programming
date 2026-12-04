#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>
#include <pthread.h>
#include <stdatomic.h>
#include <signal.h>
#include <errno.h>
#include <stdint.h>
#include <limits.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define MAX_NODES 10
#define BUFFER_SIZE 1024

#define RELEASED 0
#define REQUESTING 1
#define IN_CS 2

typedef struct {
    int socket_fd;
    int node_id;
    int active;
    char ip[INET_ADDRSTRLEN];
    int port;
    pthread_mutex_t send_lock;
} Peer;

typedef struct {
    int node_id;
    int socket_fd;
} ThreadArg;

Peer peers[MAX_NODES + 1];

int my_node_id;
int my_port;
int total_nodes;

int server_socket = -1;

atomic_int running = 1;

long long lamport_clock = 0;
long long my_request_timestamp = 0;

int process_state = RELEASED;
int pending_replies = 0;
int request_failed = 0;

int deferred_reply[MAX_NODES + 1] = {0};
int reply_received[MAX_NODES + 1] = {0};

pthread_mutex_t peer_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t state_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t clock_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t print_lock = PTHREAD_MUTEX_INITIALIZER;

pthread_cond_t reply_condition = PTHREAD_COND_INITIALIZER;

#define PRINTF(...) do { \
    pthread_mutex_lock(&print_lock); \
    printf(__VA_ARGS__); \
    fflush(stdout); \
    pthread_mutex_unlock(&print_lock); \
} while (0)


/* =====================================
   LAMPORT CLOCK
   ===================================== */

long long increment_clock()
{
    pthread_mutex_lock(&clock_lock);

    if (lamport_clock == LLONG_MAX) {
        pthread_mutex_unlock(&clock_lock);
        PRINTF("Lamport clock overflow.\n");
        exit(EXIT_FAILURE);
    }

    long long value = ++lamport_clock;

    pthread_mutex_unlock(&clock_lock);

    return value;
}

long long update_clock(long long received)
{
    pthread_mutex_lock(&clock_lock);

    if (received > lamport_clock)
        lamport_clock = received;

    if (lamport_clock == LLONG_MAX) {
        pthread_mutex_unlock(&clock_lock);
        PRINTF("Lamport clock overflow.\n");
        exit(EXIT_FAILURE);
    }

    long long value = ++lamport_clock;

    pthread_mutex_unlock(&clock_lock);

    return value;
}

void display_clock()
{
    pthread_mutex_lock(&clock_lock);

    long long value = lamport_clock;

    pthread_mutex_unlock(&clock_lock);

    PRINTF("Node %d Lamport Clock = %lld\n", my_node_id, value);
}


/* =====================================
   SOCKET UTILITIES
   ===================================== */

int send_all(int fd, const void *data, size_t length)
{
    const char *ptr = data;
    size_t sent = 0;

    while (sent < length) {

        ssize_t n = send(fd, ptr + sent, length - sent, 0);

        if (n < 0) {
            if (errno == EINTR)
                continue;

            return -1;
        }

        if (n == 0)
            return -1;

        sent += (size_t)n;
    }

    return 0;
}

int receive_line(int fd, char *buffer, size_t size)
{
    size_t used = 0;

    while (used < size - 1) {

        char ch;

        ssize_t n = recv(fd, &ch, 1, 0);

        if (n == 0)
            return 0;

        if (n < 0) {
            if (errno == EINTR)
                continue;

            return -1;
        }

        if (ch == '\n') {
            buffer[used] = '\0';
            return 1;
        }

        if (ch != '\r')
            buffer[used++] = ch;
    }

    buffer[used] = '\0';

    return -1;
}


/* =====================================
   PEER MANAGEMENT
   ===================================== */

void initialize_peers()
{
    for (int i = 1; i <= MAX_NODES; i++) {

        peers[i].socket_fd = -1;
        peers[i].node_id = i;
        peers[i].active = 0;
        peers[i].port = 0;

        strcpy(peers[i].ip, "unknown");

        pthread_mutex_init(&peers[i].send_lock, NULL);
    }
}

int register_peer(int id, int fd, const char *ip, int port)
{
    if (id < 1 || id > total_nodes || id == my_node_id)
        return -1;

    pthread_mutex_lock(&peers[id].send_lock);

    pthread_mutex_lock(&peer_lock);

    if (peers[id].active) {

        pthread_mutex_unlock(&peer_lock);
        pthread_mutex_unlock(&peers[id].send_lock);

        return -1;
    }

    peers[id].socket_fd = fd;
    peers[id].node_id = id;
    peers[id].active = 1;
    peers[id].port = port;

    snprintf(peers[id].ip, sizeof(peers[id].ip), "%s", ip);

    pthread_mutex_unlock(&peer_lock);

    pthread_mutex_unlock(&peers[id].send_lock);

    return 0;
}

int connected_peer_count()
{
    int count = 0;

    pthread_mutex_lock(&peer_lock);

    for (int i = 1; i <= total_nodes; i++) {

        if (i != my_node_id && peers[i].active)
            count++;
    }

    pthread_mutex_unlock(&peer_lock);

    return count;
}

int all_peers_connected()
{
    return connected_peer_count() == total_nodes - 1;
}


/* =====================================
   PEER DISCONNECTION
   ===================================== */

void disconnect_peer_locked(int id, int fd)
{
    int should_close = 0;

    pthread_mutex_lock(&peer_lock);

    if (peers[id].active && peers[id].socket_fd == fd) {

        peers[id].active = 0;
        peers[id].socket_fd = -1;

        should_close = 1;
    }

    pthread_mutex_unlock(&peer_lock);

    if (should_close) {

        shutdown(fd, SHUT_RDWR);
        close(fd);

        PRINTF("\nConnection with Node %d closed.\n", id);

        pthread_mutex_lock(&state_lock);

        if (process_state == REQUESTING && !reply_received[id]) {

            request_failed = 1;

            pthread_cond_broadcast(&reply_condition);
        }

        deferred_reply[id] = 0;

        pthread_mutex_unlock(&state_lock);
    }
}

void disconnect_peer(int id, int fd)
{
    pthread_mutex_lock(&peers[id].send_lock);

    disconnect_peer_locked(id, fd);

    pthread_mutex_unlock(&peers[id].send_lock);
}


/* =====================================
   SEND PROTOCOL MESSAGE
   ===================================== */

int send_message(int id, long long timestamp, const char *type)
{
    if (id < 1 || id > total_nodes)
        return -1;

    pthread_mutex_lock(&peers[id].send_lock);

    pthread_mutex_lock(&peer_lock);

    int active = peers[id].active;
    int fd = peers[id].socket_fd;

    pthread_mutex_unlock(&peer_lock);

    if (!active || fd < 0) {

        pthread_mutex_unlock(&peers[id].send_lock);

        return -1;
    }

    char buffer[BUFFER_SIZE];

    int length = snprintf(buffer, sizeof(buffer), "%lld|%s\n", timestamp, type);

    if (length < 0 || length >= BUFFER_SIZE) {

        pthread_mutex_unlock(&peers[id].send_lock);

        return -1;
    }

    int result = send_all(fd, buffer, (size_t)length);

    if (result < 0)
        disconnect_peer_locked(id, fd);

    pthread_mutex_unlock(&peers[id].send_lock);

    return result;
}


/* =====================================
   SEND REPLY
   ===================================== */

void send_reply(int id)
{
    long long timestamp = increment_clock();

    PRINTF("\nNode %d sends REPLY to Node %d\n", my_node_id, id);

    PRINTF("REPLY timestamp: %lld\n", timestamp);

    if (send_message(id, timestamp, "REPLY") < 0)
        PRINTF("Failed to send REPLY to Node %d\n", id);
}


/* =====================================
   CHAT FUNCTIONALITY
   ===================================== */

int send_chat_message(int id, const char *message)
{
    if (id < 1 || id > total_nodes || id == my_node_id) {

        PRINTF("Invalid Node ID.\n");

        return -1;
    }

    if (message == NULL || message[0] == '\0') {

        PRINTF("Message cannot be empty.\n");

        return -1;
    }

    if (strchr(message, '\n') != NULL || strchr(message, '\r') != NULL || strchr(message, '|') != NULL) {

        PRINTF("Message cannot contain | or newline characters.\n");

        return -1;
    }

    long long timestamp = increment_clock();

    char buffer[BUFFER_SIZE];

    int length = snprintf(buffer, sizeof(buffer), "%lld|CHAT|%s\n", timestamp, message);

    if (length < 0 || length >= BUFFER_SIZE) {

        PRINTF("Message is too long.\n");

        return -1;
    }

    pthread_mutex_lock(&peers[id].send_lock);

    pthread_mutex_lock(&peer_lock);

    int active = peers[id].active;
    int fd = peers[id].socket_fd;

    pthread_mutex_unlock(&peer_lock);

    if (!active || fd < 0) {

        pthread_mutex_unlock(&peers[id].send_lock);

        PRINTF("Node %d is not connected.\n", id);

        return -1;
    }

    int result = send_all(fd, buffer, (size_t)length);

    if (result < 0)
        disconnect_peer_locked(id, fd);

    pthread_mutex_unlock(&peers[id].send_lock);

    if (result == 0) {

        PRINTF("Chat message sent to Node %d.\n", id);

        return 0;
    }

    PRINTF("Failed to send chat message to Node %d.\n", id);

    return -1;
}


void broadcast_message(const char *message)
{
    if (message == NULL || message[0] == '\0') {

        PRINTF("Message cannot be empty.\n");

        return;
    }

    if (strchr(message, '\n') != NULL || strchr(message, '\r') != NULL || strchr(message, '|') != NULL) {

        PRINTF("Message cannot contain | or newline characters.\n");

        return;
    }

    int success = 0;
    int failed = 0;

    PRINTF("\nBroadcasting message...\n");

    for (int i = 1; i <= total_nodes; i++) {

        if (i == my_node_id)
            continue;

        pthread_mutex_lock(&peer_lock);

        int active = peers[i].active;

        pthread_mutex_unlock(&peer_lock);

        if (!active)
            continue;

        if (send_chat_message(i, message) == 0)
            success++;
        else
            failed++;
    }

    PRINTF("\n========== BROADCAST RESULT ==========\n");

    PRINTF("Successful recipients: %d\n", success);
    PRINTF("Failed recipients: %d\n", failed);

    PRINTF("======================================\n");
}

void display_chat_help()
{
    PRINTF("\n========== CHAT COMMANDS ==========\n");

    PRINTF("SEND <Node_ID> <Message>\n");
    PRINTF("Send a private message to one node.\n\n");

    PRINTF("BROADCAST <Message>\n");
    PRINTF("Send a message to all connected nodes.\n\n");

    PRINTF("CHAT\n");
    PRINTF("Display chat instructions.\n");

    PRINTF("===================================\n");
}


/* =====================================
   HANDLE REQUEST
   ===================================== */

void handle_request(int id, long long timestamp)
{
    int defer = 0;

    pthread_mutex_lock(&state_lock);

    PRINTF("\nNode %d received REQUEST from Node %d\n", my_node_id, id);

    if (process_state == IN_CS) {

        defer = 1;
    }
    else if (process_state == REQUESTING) {

        if (my_request_timestamp < timestamp) {

            defer = 1;
        }
        else if (my_request_timestamp == timestamp && my_node_id < id) {

            defer = 1;
        }
    }

    if (defer) {

        deferred_reply[id] = 1;

        PRINTF("REPLY deferred for Node %d\n", id);
    }

    pthread_mutex_unlock(&state_lock);

    if (!defer)
        send_reply(id);
}


/* =====================================
   HANDLE REPLY
   ===================================== */

void handle_reply(int id)
{
    pthread_mutex_lock(&state_lock);

    if (process_state == REQUESTING && !reply_received[id]) {

        reply_received[id] = 1;

        if (pending_replies > 0)
            pending_replies--;

        PRINTF("\nNode %d received REPLY from Node %d\n", my_node_id, id);

        PRINTF("Remaining replies: %d\n", pending_replies);

        if (pending_replies == 0)
            pthread_cond_broadcast(&reply_condition);
    }

    pthread_mutex_unlock(&state_lock);
}


/* =====================================
   PROCESS MESSAGE
   ===================================== */

void process_message(int id, char *message)
{
    char *separator = strchr(message, '|');

    if (!separator)
        return;

    *separator = '\0';

    errno = 0;

    char *endptr;

    long long timestamp = strtoll(message, &endptr, 10);

    if (errno != 0 || message[0] == '\0' || *endptr != '\0' || timestamp < 0) {

        PRINTF("Invalid timestamp received.\n");

        return;
    }

    char *type = separator + 1;
    char *payload = strchr(type, '|');

    if (payload != NULL) {

        *payload = '\0';
        payload++;
    }

    long long updated = update_clock(timestamp);

    if (strcmp(type, "CHAT") == 0) {

        PRINTF("\n====================================\n");

        PRINTF("CHAT MESSAGE RECEIVED\n");

        PRINTF("From Node: %d\n", id);

        PRINTF("Message: %s\n", payload ? payload : "");

        PRINTF("Message timestamp: %lld\n", timestamp);

        PRINTF("Updated Lamport clock: %lld\n", updated);

        PRINTF("====================================\n");

        return;
    }

    PRINTF("\nNode %d received %s from Node %d\n", my_node_id, type, id);

    PRINTF("Received timestamp: %lld\n", timestamp);

    PRINTF("Updated Lamport clock: %lld\n", updated);

    if (strcmp(type, "REQUEST") == 0) {

        handle_request(id, timestamp);
    }
    else if (strcmp(type, "REPLY") == 0) {

        handle_reply(id);
    }
    else if (strcmp(type, "CANCEL") == 0) {

        pthread_mutex_lock(&state_lock);

        deferred_reply[id] = 0;

        pthread_mutex_unlock(&state_lock);

        PRINTF("Cancelled deferred request from Node %d\n", id);
    }
    else {

        PRINTF("Unknown message type received.\n");
    }
}


/* =====================================
   RECEIVER THREAD
   ===================================== */

void *receiver_thread(void *arg)
{
    ThreadArg *data = arg;

    int id = data->node_id;
    int fd = data->socket_fd;

    free(data);

    char buffer[BUFFER_SIZE];
    char message[BUFFER_SIZE];

    size_t used = 0;

    int discard = 0;

    while (atomic_load(&running)) {

        ssize_t received = recv(fd, buffer, sizeof(buffer), 0);

        if (received < 0) {

            if (errno == EINTR)
                continue;

            break;
        }

        if (received == 0)
            break;

        for (ssize_t i = 0; i < received; i++) {

            char ch = buffer[i];

            if (ch == '\n') {

                if (!discard) {

                    message[used] = '\0';

                    process_message(id, message);
                }

                used = 0;
                discard = 0;
            }
            else if (!discard) {

                if (used < sizeof(message) - 1) {

                    message[used++] = ch;
                }
                else {

                    used = 0;
                    discard = 1;
                }
            }
        }
    }

    disconnect_peer(id, fd);

    return NULL;
}


/* =====================================
   START RECEIVER
   ===================================== */

int start_receiver(int id, int fd)
{
    ThreadArg *arg = malloc(sizeof(ThreadArg));

    if (!arg)
        return -1;

    arg->node_id = id;
    arg->socket_fd = fd;

    pthread_t thread;

    if (pthread_create(&thread, NULL, receiver_thread, arg) != 0) {

        free(arg);

        disconnect_peer(id, fd);

        return -1;
    }

    pthread_detach(thread);

    return 0;
}


/* =====================================
   SERVER THREAD
   ===================================== */

void *server_thread(void *arg)
{
    (void)arg;

    while (atomic_load(&running)) {

        struct sockaddr_in client;

        socklen_t length = sizeof(client);

        int sock = accept(server_socket, (struct sockaddr *)&client, &length);

        if (sock < 0) {

            if (errno == EINTR)
                continue;

            if (!atomic_load(&running))
                break;

            continue;
        }

        char message[BUFFER_SIZE];

        int result = receive_line(sock, message, sizeof(message));

        int remote_id = 0;

        if (result <= 0 || sscanf(message, "HELLO %d", &remote_id) != 1) {

            close(sock);

            continue;
        }


        if (remote_id < 1 || remote_id > total_nodes || remote_id == my_node_id) {

            send_all(sock, "ERROR\n", 6);

            close(sock);

            continue;
        }

        char ip[INET_ADDRSTRLEN] = "unknown";

        inet_ntop(AF_INET, &client.sin_addr, ip, sizeof(ip));

        if (register_peer(remote_id, sock, ip, ntohs(client.sin_port)) < 0) {

            send_all(sock, "ERROR\n", 6);

            close(sock);

            continue;
        }

        char response[64];

        snprintf(response, sizeof(response), "WELCOME %d\n", my_node_id);

        if (send_all(sock, response, strlen(response)) < 0) {

            disconnect_peer(remote_id, sock);

            continue;
        }

        long long clock = increment_clock();

        PRINTF("\nNode %d accepted connection from Node %d\n", my_node_id, remote_id);

        PRINTF("Connection event clock: %lld\n", clock);

        if (start_receiver(remote_id, sock) < 0)
            PRINTF("Could not start receiver for Node %d\n", remote_id);
    }

    return NULL;
}


/* =====================================
   CONNECT TO PEER
   ===================================== */

void connect_to_peer(const char *ip, int port)
{
    int sock = socket(AF_INET, SOCK_STREAM, 0);

    if (sock < 0) {

        perror("socket");

        return;
    }

    struct sockaddr_in address;

    memset(&address, 0, sizeof(address));

    address.sin_family = AF_INET;
    address.sin_port = htons((unsigned short)port);

    if (inet_pton(AF_INET, ip, &address.sin_addr) != 1) {

        PRINTF("Invalid IP address.\n");

        close(sock);

        return;
    }

    if (connect(sock, (struct sockaddr *)&address, sizeof(address)) < 0) {

        perror("connect");

        close(sock);

        return;
    }

    char hello[64];

    snprintf(hello, sizeof(hello), "HELLO %d\n", my_node_id);

    if (send_all(sock, hello, strlen(hello)) < 0) {

        close(sock);

        return;
    }

    char response[BUFFER_SIZE];

    int result = receive_line(sock, response, sizeof(response));

    int remote_id = 0;

    if (result <= 0 || sscanf(response, "WELCOME %d", &remote_id) != 1) {

        PRINTF("Connection rejected by remote node.\n");

        close(sock);

        return;
    }

    if (remote_id < 1 || remote_id > total_nodes || remote_id == my_node_id) {

        PRINTF("Invalid remote node ID.\n");

        close(sock);

        return;
    }

    if (register_peer(remote_id, sock, ip, port) < 0) {

        PRINTF("Node %d is already connected.\n", remote_id);

        close(sock);

        return;
    }

    long long clock = increment_clock();

    PRINTF("\nNode %d connected successfully to Node %d\n", my_node_id, remote_id);

    PRINTF("Connection event clock: %lld\n", clock);

    if (start_receiver(remote_id, sock) < 0)
        PRINTF("Could not start receiver for Node %d\n", remote_id);
}


/* =====================================
   CRITICAL SECTION
   ===================================== */

void critical_section()
{
    PRINTF("\n====================================\n");

    PRINTF("Node %d ENTERED CRITICAL SECTION\n", my_node_id);

    PRINTF("Working inside Critical Section...\n");

    sleep(3);

    PRINTF("Node %d EXITED CRITICAL SECTION\n", my_node_id);

    PRINTF("====================================\n");
}


/* =====================================
   DEFERRED REPLIES
   ===================================== */

void send_deferred_replies()
{
    int targets[MAX_NODES + 1];

    int count = 0;

    pthread_mutex_lock(&state_lock);

    process_state = RELEASED;

    for (int i = 1; i <= total_nodes; i++) {

        if (deferred_reply[i]) {

            deferred_reply[i] = 0;

            targets[count++] = i;
        }
    }

    pthread_mutex_unlock(&state_lock);

    PRINTF("\nSending deferred REPLIES...\n");

    for (int i = 0; i < count; i++) {

        send_reply(targets[i]);
    }
}


/* =====================================
   REQUEST CRITICAL SECTION
   ===================================== */

void request_critical_section()
{
    if (!all_peers_connected()) {

        PRINTF("\nConnect all nodes first.\n");

        PRINTF("Required peers: %d\n", total_nodes - 1);

        PRINTF("Connected peers: %d\n", connected_peer_count());

        return;
    }

    pthread_mutex_lock(&state_lock);

    if (process_state != RELEASED) {

        pthread_mutex_unlock(&state_lock);

        PRINTF("Already requesting or inside Critical Section.\n");

        return;
    }

    process_state = REQUESTING;

    request_failed = 0;

    my_request_timestamp = increment_clock();

    long long timestamp = my_request_timestamp;

    pending_replies = total_nodes - 1;

    memset(reply_received, 0, sizeof(reply_received));

    pthread_mutex_unlock(&state_lock);

    PRINTF("\nNode %d REQUESTS Critical Section\n", my_node_id);

    PRINTF("Request timestamp: %lld\n", timestamp);

    display_clock();

    int send_failed = 0;

    for (int i = 1; i <= total_nodes; i++) {

        if (i == my_node_id)
            continue;

        PRINTF("Sending REQUEST to Node %d\n", i);

        if (send_message(i, timestamp, "REQUEST") < 0) {

            PRINTF("REQUEST failed for Node %d\n", i);

            send_failed = 1;

            break;
        }
    }

    pthread_mutex_lock(&state_lock);

    if (send_failed)
        request_failed = 1;

    while (pending_replies > 0 && !request_failed && atomic_load(&running)) {

        pthread_cond_wait(&reply_condition, &state_lock);
    }

    if (request_failed || !atomic_load(&running)) {

        process_state = RELEASED;

        pthread_mutex_unlock(&state_lock);

        for (int i = 1; i <= total_nodes; i++) {

            if (i != my_node_id)
                send_message(i, timestamp, "CANCEL");
        }

        PRINTF("\nREQUEST aborted. A peer disconnected or sending failed.\n");

        send_deferred_replies();

        return;
    }

    process_state = IN_CS;

    pthread_mutex_unlock(&state_lock);

    critical_section();

    send_deferred_replies();

    PRINTF("\nNode %d completed its request.\n", my_node_id);
}


/* =====================================
   DISPLAY PEERS
   ===================================== */

void display_peers()
{
    int count = 0;

    PRINTF("\nConnected Peers:\n");

    pthread_mutex_lock(&peer_lock);

    for (int i = 1; i <= total_nodes; i++) {

        if (i != my_node_id && peers[i].active) {

            PRINTF("Node ID: %d | IP: %s | Port: %d\n", i, peers[i].ip, peers[i].port);

            count++;
        }
    }

    pthread_mutex_unlock(&peer_lock);

    PRINTF("Connected: %d/%d\n", count, total_nodes - 1);
}


/* =====================================
   DISPLAY STATE
   ===================================== */

void display_state()
{
    pthread_mutex_lock(&state_lock);

    if (process_state == RELEASED)
        PRINTF("State: RELEASED\n");

    else if (process_state == REQUESTING)
        PRINTF("State: REQUESTING\n");

    else
        PRINTF("State: IN_CRITICAL_SECTION\n");

    PRINTF("Remaining replies: %d\n", pending_replies);

    if (request_failed)
        PRINTF("Request status: FAILED\n");

    pthread_mutex_unlock(&state_lock);
}


/* =====================================
   START SERVER
   ===================================== */

int start_server(int port)
{
    server_socket = socket(AF_INET, SOCK_STREAM, 0);

    if (server_socket < 0)
        return -1;

    int option = 1;

    setsockopt(server_socket, SOL_SOCKET, SO_REUSEADDR, &option, sizeof(option));

    struct sockaddr_in address;

    memset(&address, 0, sizeof(address));

    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons((unsigned short)port);

    if (bind(server_socket, (struct sockaddr *)&address, sizeof(address)) < 0) {

        perror("bind");

        close(server_socket);

        server_socket = -1;

        return -1;
    }

    if (listen(server_socket, MAX_NODES) < 0) {

        perror("listen");

        close(server_socket);

        server_socket = -1;

        return -1;
    }

    PRINTF("Server started on port %d\n", port);

    return 0;
}


/* =====================================
   SHUTDOWN
   ===================================== */

void shutdown_node()
{
    atomic_store(&running, 0);

    pthread_cond_broadcast(&reply_condition);

    if (server_socket >= 0) {

        shutdown(server_socket, SHUT_RDWR);

        close(server_socket);

        server_socket = -1;
    }

    for (int i = 1; i <= total_nodes; i++) {

        if (i == my_node_id)
            continue;

        pthread_mutex_lock(&peers[i].send_lock);

        pthread_mutex_lock(&peer_lock);

        int fd = peers[i].socket_fd;

        peers[i].active = 0;
        peers[i].socket_fd = -1;

        pthread_mutex_unlock(&peer_lock);

        if (fd >= 0) {

            shutdown(fd, SHUT_RDWR);

            close(fd);
        }

        pthread_mutex_unlock(&peers[i].send_lock);
    }

    PRINTF("Node %d shutting down.\n", my_node_id);
}


/* =====================================
   MAIN
   ===================================== */

int main(int argc, char *argv[])
{
    signal(SIGPIPE, SIG_IGN);

    if (argc != 4) {

        printf("Usage: %s <Node_ID> <Port> <Total_Nodes>\n", argv[0]);

        return 1;
    }

    my_node_id = atoi(argv[1]);

    my_port = atoi(argv[2]);

    total_nodes = atoi(argv[3]);

    if (my_node_id < 1 || my_node_id > MAX_NODES || my_port < 1 || my_port > 65535 || total_nodes < 2 || total_nodes > MAX_NODES || my_node_id > total_nodes) {

        printf("Invalid arguments.\n");

        return 1;
    }

    initialize_peers();

    PRINTF("\n====================================\n");

    PRINTF("RICART-AGRAWALA ALGORITHM - PHASE 8\n");

    PRINTF("Chat + Failure Detection + Recovery\n");

    PRINTF("====================================\n");

    PRINTF("Node ID: %d\n", my_node_id);

    PRINTF("Port: %d\n", my_port);

    PRINTF("Total Nodes: %d\n", total_nodes);

    PRINTF("Initial Lamport Clock: 0\n");

    PRINTF("====================================\n");

    if (start_server(my_port) < 0) {

        perror("Server startup failed");

        return 1;
    }

    pthread_t server;

    if (pthread_create(&server, NULL, server_thread, NULL) != 0) {

        perror("pthread_create");

        close(server_socket);

        return 1;
    }

    pthread_detach(server);

    char input[BUFFER_SIZE];

    while (atomic_load(&running)) {

        char command[32] = {0};

        char ip[INET_ADDRSTRLEN] = {0};

        int port = 0;

        PRINTF("\nNode %d > ", my_node_id);

        if (!fgets(input, sizeof(input), stdin))
            break;

        if (sscanf(input, "%31s", command) != 1)
            continue;

        /* CONNECT */

        if (strcasecmp(command, "CONNECT") == 0) {

            if (sscanf(input, "%*s %15s %d", ip, &port) == 2 && port > 0 && port <= 65535) {

                connect_to_peer(ip, port);
            }
            else {

                PRINTF("Usage: CONNECT <IP> <PORT>\n");
            }
        }

        /* REQUEST */

        else if (strcasecmp(command, "REQUEST") == 0) {

            request_critical_section();
        }

        /* PEERS */

        else if (strcasecmp(command, "PEERS") == 0) {

            display_peers();
        }

        /* CLOCK */

        else if (strcasecmp(command, "CLOCK") == 0) {

            display_clock();
        }

        /* STATE */

        else if (strcasecmp(command, "STATE") == 0) {

            display_state();
        }

        /* PRIVATE CHAT */

        else if (strcasecmp(command, "SEND") == 0) {

            int id;

            char message[BUFFER_SIZE] = {0};

            if (sscanf(input, "%*s %d %1023[^\n]", &id, message) == 2) {

                send_chat_message(id, message);
            }
            else {

                PRINTF("Usage: SEND <Node_ID> <Message>\n");
            }
        }

        /* BROADCAST */

        else if (strcasecmp(command, "BROADCAST") == 0) {

            char message[BUFFER_SIZE] = {0};

            if (sscanf(input, "%*s %1023[^\n]", message) == 1) {

                broadcast_message(message);
            }
            else {

                PRINTF("Usage: BROADCAST <Message>\n");
            }
        }

        /* CHAT HELP */

        else if (strcasecmp(command, "CHAT") == 0) {

            display_chat_help();
        }

        /* HELP */

        else if (strcasecmp(command, "HELP") == 0) {

            PRINTF("\n========== AVAILABLE COMMANDS ==========\n");

            PRINTF("CONNECT <IP> <PORT>\n");
            PRINTF("REQUEST\n");
            PRINTF("PEERS\n");
            PRINTF("CLOCK\n");
            PRINTF("STATE\n");
            PRINTF("SEND <Node_ID> <Message>\n");
            PRINTF("BROADCAST <Message>\n");
            PRINTF("CHAT\n");
            PRINTF("HELP\n");
            PRINTF("QUIT\n");

            PRINTF("========================================\n");
        }

        /* QUIT */

        else if (strcasecmp(command, "QUIT") == 0) {

            break;
        }

        else {

            PRINTF("Invalid command. Type HELP.\n");
        }
    }
    shutdown_node();
    return 0;
}
