#include "tinyos.h"
#include "kernel_pipe.h"
#include "kernel_dev.h"
#include "kernel_streams.h"
#include "kernel_cc.h"
#include "kernel_sched.h"

static file_ops reader_file_ops = {
  .Open = pipe_open,
  .Read = pipe_read,
  .Write = pipe_error,
  .Close = pipe_reader_close
};

static file_ops writer_file_ops = {
  .Open = pipe_open,
  .Read = pipe_error,
  .Write = pipe_write,
  .Close = pipe_writer_close
};

int pipe_error(){
    return -1;
}

void* pipe_open(uint pipe){
    return NULL;
}


int sys_Pipe(pipe_t* pipe)
{
    /*Initialization*/
    Fid_t fid[2];
    FCB* fcb[2];

    /*Checks if there is available FCB's and if there is not then return -1*/
    if(FCB_reserve(2, fid, fcb)==0)
    {
        return -1;
    }

    pipe_cb* new_pipe;
    new_pipe=(pipe_cb*)xmalloc(sizeof(pipe_cb));
    pipe->read=fid[0];
    pipe->write=fid[1];
    new_pipe->w_position=0;
    new_pipe->r_position=0;
    new_pipe->buffer_size=0;
    new_pipe->has_space=COND_INIT;
    new_pipe->has_data=COND_INIT;
    new_pipe->reader=fcb[0];
    new_pipe->writer=fcb[1];
    

    fcb[0]->streamobj=new_pipe;
    fcb[0]->streamfunc=&reader_file_ops;

    fcb[1]->streamobj=new_pipe;
    fcb[1]->streamfunc=&writer_file_ops;

    
    return 0;
}


int pipe_write(void* pipecb_t, const char *buf, unsigned int n){
	pipe_cb* pipe=(pipe_cb*) pipecb_t;

	//Ckecks
	if(pipe==NULL){
		return -1;
	}

	if(pipe->writer==NULL){
		return -1;
	}

	while(pipe->buffer_size==PIPE_BUFFER_SIZE && pipe->reader!=NULL){
		kernel_wait(&pipe->has_space,SCHED_PIPE);
	}


	if(pipe->reader==NULL){
		return -1;
	}


	for(int i=0; i<n;i++){
		
		if(pipe->buffer_size==PIPE_BUFFER_SIZE){
			kernel_broadcast(&pipe->has_data);
			return i;
		}

		pipe->BUFFER[pipe->w_position]=buf[i];
		pipe->w_position=(pipe->w_position+1)%PIPE_BUFFER_SIZE;
		pipe->buffer_size++;
	}

	kernel_broadcast(&pipe->has_data);

    return n;
}


int pipe_read(void* pipecb_t, char *buf, unsigned int n){
	pipe_cb* pipe = (pipe_cb*) pipecb_t;
	
	if(pipe==NULL){
		return -1;
	}

	if(pipe->reader==NULL){
		return -1;
	}

	while(pipe->writer!=NULL && pipe->buffer_size==0){
		kernel_wait(&pipe->has_data, SCHED_PIPE);
	}
	
		
	for (int i=0; i<n; i++){
		
		if(pipe->buffer_size==0){
			kernel_broadcast(&pipe->has_space);
			return i;
		}

		buf[i]=pipe->BUFFER[pipe->r_position];
		pipe->r_position=(pipe->r_position+1)%PIPE_BUFFER_SIZE; 
		pipe->buffer_size--;

		if(buf[i]==EOF)
			return 0;
	}

	/*Wake up the to condition variable of the writer*/
	kernel_broadcast(&pipe->has_space);
  	return n;
}


int pipe_writer_close(void* _pipecb){
	//casting
	pipe_cb* pipe=(pipe_cb*) _pipecb;

	if(pipe==NULL){
		return -1;
	}

	pipe->writer=NULL;

	kernel_broadcast(&pipe->has_data);

    return 0;
}


int pipe_reader_close(void* _pipecb){
	//casting
	pipe_cb* pipe=(pipe_cb*) _pipecb;

	if(pipe==NULL){
		return -1;
	}

	pipe->reader=NULL;	/*We close the to read end*/

	if(pipe->writer==NULL){	/*check if both of ends are closed in order to free the pipe*/
		free(pipe);
	}else{	/*else there is still space to write*/
		kernel_broadcast(&pipe->has_space);
	}

    return 0;
}
