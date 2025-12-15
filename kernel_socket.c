#include "kernel_socket.h"
#include "tinyos.h"
#include "kernel_pipe.h"
#include "kernel_dev.h"
#include "kernel_streams.h"
#include "kernel_cc.h"
#include "kernel_sched.h"
#include "stddef.h" 
#include "stdio.h"


static file_ops socket_file_ops = {
  .Open = socket_open,
  .Read = socket_read,
  .Write = socket_write,
  .Close = socket_close
};


void* socket_open(uint socket){
	return NULL;
}


int socket_write(void* socketcb_t, const char *buf, unsigned int n){
	socket_cb* socket = (socket_cb*) socketcb_t;

	if (socket==NULL){
		return -1;
	}

	if(socket->type!=SOCKET_PEER){
		return -1;
	}

	if(socket->socket_union.peer_s->write_pipe==NULL){
		return -1;
	}

	return pipe_write(socket->socket_union.peer_s->write_pipe, buf, n);
}

	
int socket_read(void* socketcb_t, char *buf, unsigned int n){
	socket_cb* socket = (socket_cb*) socketcb_t;

	if (socket==NULL){
		return -1;
	}

	if(socket->type!=SOCKET_PEER){
		return -1;
	}

	if(socket->socket_union.peer_s->read_pipe==NULL){
		return -1;
	}

	return pipe_read(socket->socket_union.peer_s->read_pipe, buf, n);
}


int socket_close(void* _socketcb){

    socket_cb* socket=(socket_cb*) _socketcb;

    if(socket==NULL){
        return -1;
    }

    socket->fcb->streamobj=NULL;

    switch(socket->type){
        case SOCKET_LISTENER:
            PORT_MAP[socket->port]=NULL;
            kernel_broadcast(&socket->socket_union.listener_s->req_available);
            if(socket->refcount == 0){
                free(socket);
            }
            break;
        case SOCKET_PEER:
            pipe_reader_close(socket->socket_union.peer_s->read_pipe);
            pipe_writer_close(socket->socket_union.peer_s->write_pipe);
            if(socket->socket_union.peer_s->peer){
                socket->socket_union.peer_s->peer->socket_union.peer_s->peer = NULL;
            }
            if(socket->refcount==0){
                free(socket);
            }
            break;
        case SOCKET_UNBOUND:
            if(socket->refcount==0){
                free(socket);
            }
            break;
        default:
            break;
    }
    
    return 0;
}


Fid_t sys_Socket(port_t port)
{
    if(port<0 || port > MAX_PORT){
        return NOFILE;
    }

    /*Initialization*/
    Fid_t fid[1];
    FCB* fcb[1];

    /*Check if there is available FCB's and if there is not then return -1*/
    if(FCB_reserve(1, fid, fcb)==0){
        return NOFILE;
    }

    socket_cb* new_socket;
    new_socket=(socket_cb*)xmalloc(sizeof(socket_cb));
    new_socket->refcount=1;
    new_socket->fcb=fcb[0];	/*Check at tests*/
    new_socket->type=SOCKET_UNBOUND;
    new_socket->socket_union.unbound_s=(unbound_socket*)xmalloc(sizeof(unbound_socket));
    rlnode_init(&(new_socket->socket_union.unbound_s->unbound_socket), NULL);
    new_socket->port=port;
    fcb[0]->streamobj = new_socket;
    fcb[0]->streamfunc = &socket_file_ops;

    return fid[0];
}

int sys_Listen(Fid_t sock)
{
	/*First check if file id is illegal*/
	if (sock<0 || sock>MAX_FILEID-1){
		return -1;
	}

	/*Get fcb from sock*/
	FCB* fcb=get_fcb(sock);

	if(fcb==NULL){
		return -1;
	}

	socket_cb* socket=fcb->streamobj;

	if(socket==NULL){
		return -1;
	}

	if(socket->port==NOPORT){
		return -1;
	}

	if(socket->type!=SOCKET_UNBOUND){
		return -1;
	}

	/*The socket has already been initialized*/
	/*The port bound to the socket is occupied by another listener*/
	/*If it is initialized then we don't want the PORT_MAP type to be SOCKET_LISTENER*/
	if(PORT_MAP[socket->port]!=NULL && PORT_MAP[socket->port]->type==SOCKET_LISTENER){
		return -1;
	}

	socket->type=SOCKET_LISTENER;
	socket->socket_union.listener_s=(listener_socket*)xmalloc(sizeof(listener_socket));
	rlnode_init(&(socket->socket_union.listener_s->queue), NULL);
	socket->socket_union.listener_s->req_available=COND_INIT;
	PORT_MAP[socket->port]=socket;
	return 0;
}


Fid_t sys_Accept(Fid_t lsock)
{
    if(lsock<0 || lsock>MAX_FILEID-1){
    	return NOFILE;
    }

    FCB* fcb=get_fcb(lsock);

    if(fcb==NULL){
        return NOFILE;
    }

    socket_cb* socket = fcb->streamobj;

    //Furthermore checks
    if(socket==NULL){
        return NOFILE;
    }

    if(socket->type!=SOCKET_LISTENER){
        return NOFILE;
    }

    socket->refcount++;		//increase refcount

    //wait for request 
    while(is_rlist_empty(&socket->socket_union.listener_s->queue) && PORT_MAP[socket->port]!=NULL){
        kernel_wait(&socket->socket_union.listener_s->req_available, SCHED_USER);
    }
    
    if(PORT_MAP[socket->port]==NULL){
        socket->refcount--;  
        return NOFILE;
    }
    
    if(socket==NULL || socket->type!=SOCKET_LISTENER || socket!=PORT_MAP[socket->port]){
        socket->refcount--;  
        return NOFILE;
    }

    rlnode* request = rlist_pop_front(&(socket->socket_union.listener_s->queue));

    if(request==NULL){
    	return NOFILE;
    }

    socket_cb* client=request->connection_request->peer;           

	Fid_t new_peer=sys_Socket(socket->port);

	if(new_peer==NOFILE){
		return NOFILE;
	}

	request->connection_request->admitted=1;
	client->type=SOCKET_PEER;
	socket_cb* server = get_fcb(new_peer)->streamobj;

	if(server==NULL){
        return NOFILE;
    }

    server->type=SOCKET_PEER;

	pipe_cb* pipe_cb1;
	pipe_cb* pipe_cb2;

	pipe_cb1=(pipe_cb*)xmalloc(sizeof(pipe_cb));
	pipe_cb1->w_position=0;
    pipe_cb1->r_position=0;
    pipe_cb1->buffer_size=0;
    pipe_cb1->has_space=COND_INIT;
    pipe_cb1->has_data=COND_INIT;
    
    pipe_cb2=(pipe_cb*)xmalloc(sizeof(pipe_cb));
	pipe_cb2->w_position=0;
    pipe_cb2->r_position=0;
    pipe_cb2->buffer_size=0;
    pipe_cb2->has_space=COND_INIT;
    pipe_cb2->has_data=COND_INIT;

    if(pipe_cb1 == NULL || pipe_cb2 == NULL){
	    return NOFILE;
	}

	pipe_cb1->reader=server->fcb;
    pipe_cb1->writer=client->fcb;

	pipe_cb2->reader=client->fcb;
    pipe_cb2->writer=server->fcb;


	/*make the connections*/
	server->socket_union.peer_s->write_pipe = pipe_cb1;
    server->socket_union.peer_s->read_pipe = pipe_cb2;
    server->socket_union.peer_s->peer = client;

    client->socket_union.peer_s->read_pipe = pipe_cb1;
    client->socket_union.peer_s->write_pipe = pipe_cb2;
    client->socket_union.peer_s->peer = server;
 
    kernel_signal(&request->connection_request->connected_cv);

    socket->refcount--;

    if(socket->refcount==0){
        free(socket);
    }

    return new_peer;

}


int sys_Connect(Fid_t sock, port_t port, timeout_t timeout)
{
    if(sock<0 || sock>MAX_FILEID){
		return -1;
	}

	if(port<1 || port>MAX_PORT){
		return -1;
	}

	/*Get fcb from sock*/
	FCB* fcb=get_fcb(sock);

	if(fcb==NULL){
		return NOFILE;
	}

	socket_cb* socket=fcb->streamobj;

	if(socket==NULL){
		return NOFILE;
	}

	if(socket->type!=SOCKET_UNBOUND){
    	return NOFILE;
	}

	if(PORT_MAP[port]==NULL || PORT_MAP[port]->type!=SOCKET_LISTENER){
		return -1;
	}

	/*Initializing Connection Request*/
	connection_request* request=xmalloc(sizeof(connection_request));
    request->admitted=0;
    request->connected_cv=COND_INIT;
    request->peer=socket;
    request->peer->refcount++;

    rlnode_init(&request->queue_node, request);

    rlist_push_back(&(PORT_MAP[port]->socket_union.listener_s->queue), &request->queue_node);

    kernel_signal(&(PORT_MAP[port]->socket_union.listener_s->req_available));

    while(request->admitted==0){
    	if(kernel_timedwait(&request->connected_cv, SCHED_USER,timeout)==0){
    		return -1;
    	}
    }

    request->peer->refcount--;
    return 0;
}


int sys_ShutDown(Fid_t sock, shutdown_mode how)
{
	FCB* fcb=get_fcb(sock);

	if(fcb==NULL){
		return -1;
	}

	socket_cb* socket=fcb->streamobj;

	if(socket==NULL){
		return -1;
	}

	if(socket->type!=SOCKET_PEER){
		return -1;
	}	

	switch(how){
		case SHUTDOWN_READ:
			return pipe_reader_close(socket->socket_union.peer_s->read_pipe);
			break;
		case SHUTDOWN_WRITE:
			return pipe_writer_close(socket->socket_union.peer_s->write_pipe);
			break;
		case SHUTDOWN_BOTH:
			if(!pipe_reader_close(socket->socket_union.peer_s->read_pipe) && !pipe_writer_close(socket->socket_union.peer_s->write_pipe)){
				return 0;
			}
			return -1;
			break;
		default:
			break;
	}

    return 0;
}