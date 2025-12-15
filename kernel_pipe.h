#ifndef __KERNEL_PIPE_H
#define __KERNEL_PIPE_H

#define PIPE_BUFFER_SIZE 4096 //from 4k to 16k bytes
#include "tinyos.h"
#include "kernel_streams.h"

typedef struct pipe_control_block {
FCB *reader, *writer;
CondVar has_space; /* For blocking writer if no space is available */

CondVar has_data; /* For blocking reader until data are available */

int buffer_size;

int w_position, r_position; /* write, read position in buffer (it depends on your implementation of bounded buffer, i.e. alternatively pointers can be used)*/

char BUFFER[PIPE_BUFFER_SIZE]; /* bounded (cyclic) byte buffer */
} pipe_cb;


int sys_Pipe(pipe_t* pipe);
int pipe_write(void* pipecb_t, const char *buf, unsigned int n);
int pipe_read(void* pipecb_t, char *buf, unsigned int n);
int pipe_writer_close(void* _pipecb);
int pipe_reader_close(void* _pipecb);
void* pipe_open(uint pipe);
int pipe_error();
int remaining_seats(pipe_cb* pipecb_t);



#endif
