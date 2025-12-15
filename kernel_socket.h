#ifndef __KERNEL_SOCKET_H
#define __KERNEL_SOCKET_H

#include "tinyos.h"
#include "kernel_streams.h"
#include "kernel_pipe.h"


typedef struct  socket_control_block socket_cb;
typedef struct listener_socket listener_socket;
typedef struct unbound_socket unbound_socket;
typedef struct peer_socket peer_socket;
typedef struct connection_request connection_request;

socket_cb* PORT_MAP[MAX_PORT];

typedef enum {
    SOCKET_LISTENER,
    SOCKET_UNBOUND, 
    SOCKET_PEER 
} socket_type;

typedef struct listener_socket{
    rlnode queue;
    CondVar req_available;
}listener_socket;

typedef struct unbound_socket{
    rlnode unbound_socket;
}unbound_socket;

typedef struct peer_socket{
    socket_cb* peer;
    pipe_cb* write_pipe;
    pipe_cb* read_pipe;
}peer_socket;


typedef struct socket_control_block {
    uint refcount;
    FCB* fcb;
    socket_type type;
    port_t port;

    union{
        listener_socket* listener_s;
        unbound_socket* unbound_s;
        peer_socket* peer_s;
    }socket_union;

} socket_cb;

typedef struct connection_request {
    int admitted;
    socket_cb* peer;

    CondVar connected_cv;
    rlnode queue_node;
} connection_request;


void initialize_portmap();
int socket_setType(socket_cb* socket, socket_type type);
Fid_t sys_Socket(port_t port);
void* socket_open(uint socket);
int socket_write(void* socketcb_t, const char *buf, unsigned int n);
int socket_read(void* socketcb_t, char *buf, unsigned int n);
int socket_close(void* _socketcb);
int sys_Listen(Fid_t sock);
Fid_t sys_Accept(Fid_t lsock);
int sys_Connect(Fid_t sock, port_t port, timeout_t timeout);
int sys_ShutDown(Fid_t sock, shutdown_mode how);

#endif