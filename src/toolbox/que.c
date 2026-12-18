/*
   Copyright 2016 Vanderbilt University

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

#include <tbx/apr_pool_wrapper.h>
#include <apr_time.h>
#include <apr_thread_cond.h>
#include <apr_thread_mutex.h>
#include <fcntl.h>
#include <sys/select.h>
#include <unistd.h>
#include <tbx/log.h>
#include <tbx/que.h>
#include <tbx/type_malloc.h>

//************************************************************************************
// A que of fixed size objects shared between threads.  Puts copy objects in and gets
// copy them out in the order they were put.  Once the que is marked finished no more
// puts are accepted, and gets return what's left and then TBX_QUE_FINISHED.
//
// A dt of TBX_QUE_BLOCK waits as long as it takes.  Any other dt waits at most
// that long, in microseconds, and 0 doesn't wait at all.
//************************************************************************************

struct tbx_que_s {
    apr_pool_t *mpool;
    apr_thread_cond_t *get_cond;
    apr_thread_cond_t *put_cond;
    apr_thread_mutex_t *lock;
    char *array;
    int n_objects;
    int object_size;
    int slot;
    int n_used;
    int get_waiting;
    int put_waiting;
    int finished;
};

//************************************************************************************
// tbx_que_set_finished - Marks the que finished.  Puts are refused from now on and
//     the gets return what's left and then TBX_QUE_FINISHED.
//************************************************************************************

void tbx_que_set_finished(tbx_que_t *q)
{
    apr_thread_mutex_lock(q->lock);
    q->finished = TBX_QUE_FINISHED;

    //** Wake anyone waiting so they see it
    if (q->get_waiting > 0) apr_thread_cond_broadcast(q->get_cond);
    if (q->put_waiting > 0) apr_thread_cond_broadcast(q->put_cond);
    apr_thread_mutex_unlock(q->lock);

}

//************************************************************************************
// tbx_que_get_finished - Returns 1 if the que is marked finished, even if objects are
//     left in it, and 0 otherwise
//************************************************************************************

int tbx_que_get_finished(tbx_que_t *q)
{
    int n;

    apr_thread_mutex_lock(q->lock);
    n = (q->finished == TBX_QUE_FINISHED) ? 1 : 0;
    apr_thread_mutex_unlock(q->lock);

    return(n);
}

//************************************************************************************
// tbx_que_is_finished - Returns 1 if the que is marked finished and empty and 0 otherwise
//************************************************************************************

int tbx_que_is_finished(tbx_que_t *q)
{
    int done;

    apr_thread_mutex_lock(q->lock);
    done = ((q->n_used == 0) && (q->finished == TBX_QUE_FINISHED)) ? 1 : 0;
    apr_thread_mutex_unlock(q->lock);

    return(done);
}


//************************************************************************************
// tbx_que_count - Returns the number of objects in the que
//************************************************************************************

int tbx_que_count(tbx_que_t *q)
{
    int n;

    apr_thread_mutex_lock(q->lock);
    n = q->n_used;
    apr_thread_mutex_unlock(q->lock);
    return(n);
}

//************************************************************************************
// tbx_que_destroy - Destroys the que and any objects left in it.  Nobody can be using it.
//************************************************************************************

void tbx_que_destroy(tbx_que_t *q)
{

    apr_thread_mutex_destroy(q->lock);
    apr_thread_cond_destroy(q->get_cond);
    apr_thread_cond_destroy(q->put_cond);
    tbx_apr_pool_destroy(q->mpool);

    tbx_free(q->array);
    tbx_free(q);
    return;
}

//************************************************************************************
// tbx_que_create - Creates a que holding up to n_objects objects of object_size bytes each.
//     Sizes and offsets in the array are size_t so it can be over 2GB.
//************************************************************************************

tbx_que_t *tbx_que_create(int n_objects, int object_size)
{
    tbx_que_t *q;

    tbx_type_malloc_clear(q, tbx_que_t, 1);
    tbx_type_malloc_clear(q->array, char, (size_t)n_objects*object_size);

    assert_result(tbx_apr_pool_create(&(q->mpool), NULL), APR_SUCCESS);
    apr_thread_mutex_create(&(q->lock), APR_THREAD_MUTEX_DEFAULT, q->mpool);
    apr_thread_cond_create(&(q->get_cond), q->mpool);
    apr_thread_cond_create(&(q->put_cond), q->mpool);

    q->n_objects = n_objects;
    q->object_size = object_size;
    q->slot = 0;
    q->n_used = 0;
    q->get_waiting = 0;
    q->put_waiting = 0;

    return(q);
}

//************************************************************************************
// _que_wait - Waits on cond with the lock held.  With TBX_QUE_BLOCK there's no time
//     limit.  Otherwise it waits for what's left of dt since stime.  Returns 0 after
//     waiting, or TBX_QUE_TIMEOUT without waiting if the time is up.
//************************************************************************************

static int _que_wait(tbx_que_t *q, apr_thread_cond_t *cond, int *n_waiting, apr_time_t dt, apr_time_t stime)
{
    apr_time_t left;

    if (dt == TBX_QUE_BLOCK) {
        (*n_waiting)++;
        apr_thread_cond_wait(cond, q->lock);
        (*n_waiting)--;
        return(0);
    }

    left = dt - (apr_time_now() - stime);
    if (left < 0) return(TBX_QUE_TIMEOUT);

    (*n_waiting)++;
    apr_thread_cond_timedwait(cond, q->lock, left);
    (*n_waiting)--;
    return(0);
}

//************************************************************************************
// tbx_que_{bulk}_put commands
//************************************************************************************

static int _tbx_que_bulk_put(tbx_que_t *q, int n_objects, void *objects, apr_time_t dt, apr_time_t stime)
{
    int i, n, slot;

    while (1) {
        if (q->finished == TBX_QUE_FINISHED) return(TBX_QUE_FINISHED);  //** No more puts once it's finished

        if (q->n_used < q->n_objects) {  //** Got space
            n = 0;
            if (objects != NULL) {
                i = q->n_objects - q->n_used;
                n = (i > n_objects) ? n_objects : i;
                for (i=0; i<n; i++) {
                    slot = (q->n_used + q->slot) % q->n_objects;
                    memcpy(q->array + (size_t)slot*q->object_size, (char *)objects + (size_t)i*q->object_size, q->object_size);
                    q->n_used++;
                }

            }

            //** Check if someone is waiting
            if (q->get_waiting > 0) apr_thread_cond_broadcast(q->get_cond);
            if (q->put_waiting > 0) apr_thread_cond_broadcast(q->put_cond);

            return(n);
        }

        //** If we made it here we have to wait for a slot to become free
        if (_que_wait(q, q->put_cond, &(q->put_waiting), dt, stime) != 0) return(TBX_QUE_TIMEOUT);
    }
}

//************************************************************************************
// tbx_que_bulk_put - Puts up to n_objects objects on the que.  It waits up to dt for
//     space and puts as many as fit, so it can put fewer than asked.  Returns the
//     number put, TBX_QUE_TIMEOUT if there was no space in time, or TBX_QUE_FINISHED
//     if the que is marked finished.  With objects NULL nothing is put: it waits
//     for space the same way, wakes anyone waiting and returns 0.
//************************************************************************************

int tbx_que_bulk_put(tbx_que_t *q, int n_objects, void *objects, apr_time_t dt)
{
    int n;
    apr_time_t stime;

    stime = apr_time_now();
    apr_thread_mutex_lock(q->lock);
    n = _tbx_que_bulk_put(q, n_objects, objects, dt, stime);
    apr_thread_mutex_unlock(q->lock);

    return(n);
}

//************************************************************************************
// tbx_que_put - Puts one object on the que.  Returns 0 if it was put, or else
//     TBX_QUE_TIMEOUT or TBX_QUE_FINISHED the way tbx_que_bulk_put() does.
//************************************************************************************

int tbx_que_put(tbx_que_t *q, void *object, apr_time_t dt)
{
    int n;

    n = tbx_que_bulk_put(q, 1, object, dt);

    return((n == 1) ? 0 : n);
}

//************************************************************************************
// tbx_que_{bulk}_get commands
//************************************************************************************

static int _tbx_que_bulk_get(tbx_que_t *q, int n_objects, void *objects, apr_time_t dt, apr_time_t stime)
{
    int i, n;

    while (1) {
        if (q->n_used > 0) {  //** Got an object
            n = (q->n_used > n_objects) ? n_objects : q->n_used;
            if (objects != NULL) {
                for (i=0; i<n; i++) {
                    q->slot = q->slot % q->n_objects;
                    memcpy((char *)objects + (size_t)i*q->object_size, q->array + (size_t)q->slot*q->object_size, q->object_size);
                    q->n_used--;
                    q->slot++;
                }
            }

            //** Check if someone is waiting
            if (q->get_waiting > 0) apr_thread_cond_broadcast(q->get_cond);
            if (q->put_waiting > 0) apr_thread_cond_broadcast(q->put_cond);

            return(n);
        } else if (q->finished == TBX_QUE_FINISHED) {  //** See if we kick out
            return(TBX_QUE_FINISHED);
        }

        //** If we made it here we have to wait for some data
        if (_que_wait(q, q->get_cond, &(q->get_waiting), dt, stime) != 0) return(TBX_QUE_TIMEOUT);
    }
}

//************************************************************************************
// tbx_que_bulk_get - Gets up to n_objects objects from the que.  It waits up to dt
//     for one and gets as many as are there, so it can get fewer than asked.  Returns
//     the number gotten, TBX_QUE_TIMEOUT if none came in time, or TBX_QUE_FINISHED if
//     the que is marked finished and empty.  With objects NULL nothing is removed: it
//     returns how many it would have gotten.
//************************************************************************************

int tbx_que_bulk_get(tbx_que_t *q, int n_objects, void *objects, apr_time_t dt)
{
    int n;
    apr_time_t stime;

    stime = apr_time_now();
    apr_thread_mutex_lock(q->lock);
    n = _tbx_que_bulk_get(q, n_objects, objects, dt, stime);
    apr_thread_mutex_unlock(q->lock);

    return(n);
}

//************************************************************************************
// tbx_que_get - Gets one object from the que.  Returns 0 if it got one, or else
//     TBX_QUE_TIMEOUT or TBX_QUE_FINISHED the way tbx_que_bulk_get() does.
//************************************************************************************

int tbx_que_get(tbx_que_t *q, void *object, apr_time_t dt)
{
    int n;

    n = tbx_que_bulk_get(q, 1, object, dt);

    return((n == 1) ? 0 : n);
}
