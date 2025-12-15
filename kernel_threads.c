#include "tinyos.h"
#include "kernel_sched.h"
#include "kernel_proc.h"
#include "kernel_cc.h"
#include <assert.h>
#include "kernel_streams.h"


/*new method for multithreading(it will be given as an argument to spawn which is called in create_thread())*/
void start_main_multithread(){

  int exitval;

  /*We need the current thread*/
  TCB* tcb=cur_thread();
  /*Initialization*/
  Task call= tcb->ptcb->task;
  int argl=tcb->ptcb->argl;
  void* args=tcb->ptcb->args;

  exitval=call(argl,args);

  sys_ThreadExit(exitval);
}

/** 
  @brief Create a new thread in the current process.
  */
Tid_t sys_CreateThread(Task task, int argl, void* args)
{ 
  TCB* newtcb;
  PCB *curproc = CURPROC;  /* cache for efficiency */
  PTCB* newptcb;


  /*Allocate space for the new PTCB*/ 
  newptcb=(PTCB*)xmalloc(sizeof(PTCB));

  /*Spawn new thread */
  newtcb=spawn_thread(curproc,start_main_multithread);

  /*PTCB points to TCB*/
  newptcb->tcb=newtcb;
  /*TCB points to PTCB*/
  newtcb->ptcb=newptcb;

  /*Initializing PTCB*/
  newptcb->task=task;
  newptcb->argl=argl;
  newptcb->args=args;

  newptcb->exited=0;
  newptcb->detached=0;
  newptcb->exit_cv=COND_INIT;

  newptcb->refcount=0; /*Nobody's waiting PTCB*/

  /*Initialize PTCB list node*/
  newptcb->ptcb_list_node= *rlnode_init(&newptcb->ptcb_list_node,newptcb);

  /*Push back node of PTCB list to the last position*/ 
  rlist_push_back(&curproc->ptcb_list, &newptcb->ptcb_list_node); //

  /*Increase thread count because a new thread has been created*/
  curproc->thread_count++;

  /*Wake up the TCB node*/
  wakeup(newtcb);

  /*Return the ID of the new PTCB*/
  return (Tid_t) newptcb;
}


/**
  @brief Return the Tid of the current thread.
 */
Tid_t sys_ThreadSelf()
{
	return (Tid_t) cur_thread()->ptcb;
}


/**
  @brief Join the given thread.
  */
int sys_ThreadJoin(Tid_t tid, int* exitval)
{
	PTCB* ptcb=(PTCB*) tid;   /*tid is the pointer to ptcb of the thread we want to join*/

  /*Checks for thread. If we pass the if statements, this means that the thread exists*/

  
  /*Search and return the first node whose key is equal to a given key, else return null*/
  /*Search in the PTCB list the given PTCB*/
  rlnode* i=rlist_find(&(CURPROC->ptcb_list),ptcb ,NULL);

  /*First check: If there is no thread with the given tid in the process*/
  /*That means that the PTCB is NULL, so return -1*/
   if(i==NULL){
    return -1;
  }

  /*Second check: If the thread wants to join itself,return -1*/
   if(tid==sys_ThreadSelf()){
    return -1;
  }

  /*Third check: If the thread is detached,return -1*/
  if( ptcb->detached==1){
    return -1;
  }


  /*We have passed the statements, so we increase the refcount because someone is waiting for the given thread*/
  ptcb->refcount++;
  
  /*While PTCB is not exited, call kernel_wait()*/
  while(ptcb->exited==0){
    
    /*cur_thread stops running, yield is being called with cause SCHED_USER*/
     kernel_wait(&(ptcb->exit_cv), SCHED_USER);
    /*If PTCB is detached, then return -1*/
    if(ptcb->detached==1){
      return -1;
    }
  }

  /*If exitval is not NULL, then return its exit status in `*exitval`.*/
  if(exitval != NULL){
      *exitval=ptcb->exitval;
  }

  /*Decrease refcount because a PTCB has exited*/
  ptcb->refcount--;

  /*Nobody's waiting the TCB so we can delete it*/
  if(ptcb->refcount==0){
    rlist_remove(&ptcb->ptcb_list_node);
    free(ptcb);
  }

  return 0;
}



/**
  @brief Detach the given thread.
  */
int sys_ThreadDetach(Tid_t tid)
{
PTCB* ptcb=(PTCB*) tid;   /*tid is the pointer to ptcb of the thread we want to join*/
   
    /*Search and return the first node whose key is equal to a given key, else return null*/
    /*Search in the PTCB list the given PTCB*/
    rlnode* i=rlist_find(&(CURPROC->ptcb_list),ptcb ,NULL);

    /*First check: If there is no thread with the given tid in the process*/
    /*That means that the PTCB is NULL, so return -1*/
    if(i==NULL){
      return -1;
    }
    
    /*Second check: If the thread is exited,return -1*/
    if(ptcb->exited==1){
     return -1;
    }

    /*We have passed the statements, so we make the flag detached=1 and refcount=0*/
    ptcb->detached=1; /*it is detached, so nobody is waiting for it*/
    ptcb->refcount=0;

    /*Wakes up the threads that wait to be joined*/
    /*We call kernel_broadcast() in order to leave the while loop kernel_wait() in sys_ThreadJoin*/
    kernel_broadcast(&ptcb->exit_cv);

  return 0;
}

/**
  @brief Terminate the current thread.
  */
void sys_ThreadExit(int exitval)
{
  
  PCB *curproc = CURPROC;  /* cache for efficiency */
  TCB* tcb=cur_thread();
  PTCB* ptcb=tcb->ptcb;
  
  /*We decrease the thread_count because we want to delete the thread*/
  curproc->thread_count--;

  /*we make the flag exited=1, because user calls exit*/
  ptcb->exited=1;
  /*We make the exitval of PTCB to be the exitval that the user has given*/
  ptcb->exitval=exitval;
  /*Wakes up the threads that wait to be joined*/
  /*We call kernel_broadcast() in order to leave the while loop kernel_wait() in sys_ThreadJoin*/
  kernel_broadcast(&ptcb->exit_cv);

  /*If it is the last thread, we need to clean */
  if(curproc->thread_count==0){

/*If PCB is a parent, it has to wait for its children to be exited, and then it will be cleaned*/

    /*Check if it's not the first process*/
    if(get_pid(curproc)!=1){

  /*copied from sys_Exit*/

 /* Reparent any children of the exiting process to the 
       initial task */
    PCB* initpcb = get_pcb(1);
    while(!is_rlist_empty(& curproc->children_list)) {
      rlnode* child = rlist_pop_front(& curproc->children_list);
      child->pcb->parent = initpcb;
      rlist_push_front(& initpcb->children_list, child);
    }

    /* Add exited children to the initial task's exited list 
       and signal the initial task */
    if(!is_rlist_empty(& curproc->exited_list)) {
      rlist_append(& initpcb->exited_list, &curproc->exited_list);
      kernel_broadcast(& initpcb->child_exit);
    }

    /* Put me into my parent's exited list */
    rlist_push_front(& curproc->parent->exited_list, &curproc->exited_node);
    kernel_broadcast(& curproc->parent->child_exit);

  }
    assert(is_rlist_empty(& curproc->children_list));
    assert(is_rlist_empty(& curproc->exited_list));


  /* 
    Do all the other cleanup we want here, close files etc. 
   */

  /* Release the args data */
  if(curproc->args) {
    free(curproc->args);
    curproc->args = NULL;
  }

  /* Clean up FIDT */
  for(int i=0;i<MAX_FILEID;i++) {
    if(curproc->FIDT[i] != NULL) {
      FCB_decref(curproc->FIDT[i]);
      curproc->FIDT[i] = NULL;
    }
  }

  /* Disconnect my main_thread */
  curproc->main_thread = NULL;

  /* Now, mark the process as exited. */
  curproc->pstate = ZOMBIE;

  }

  /*end of copy*/

 
  /* Bye-bye cruel world */
  /*Makes the status of the TCB exited, so in the next gain it will be released*/
  kernel_sleep(EXITED, SCHED_USER);
}

