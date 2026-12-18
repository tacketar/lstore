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

#define _log_module_index 111

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "stack.h"
#include "tbx/log.h"
#include "tbx/tbx_decl.h"
#include "tbx/type_malloc.h"

#define MOVE_NOTHING 0
#define MOVE_TOP     1
#define MOVE_BOTTOM  2
#define MOVE_BOTH    3

// Accessors
tbx_stack_ele_t * tbx_stack_get_top(tbx_stack_t * stack) {
    return stack->top;
}

tbx_stack_ele_t * tbx_stack_ele_get_down(tbx_stack_ele_t * stack) {
    return stack->down;
}

// Boilerplate for tbs_stack_t
//TBX_TYPE_SIZEOF_DEFAULT(tbx_stack_t, tbx_stack);
//TBX_TYPE_INIT_DEFAULT(tbx_stack_t, tbx_stack);
//TBX_TYPE_FINI_DEFAULT(tbx_stack_t, tbx_stack);
//TBX_TYPE_NEW_DEFAULT(tbx_stack_t, tbx_stack);
//-TBX_TYPE_DEL_DEFAULT(tbx_stack_t, tbx_stack);

//**************************************
// tbx_stack_init
//**************************************

int tbx_stack_init(tbx_stack_t *stack)
{
    memset(stack, 0, sizeof(tbx_stack_t));
    return(0);
}

//**************************************
// tbx_stack_new - Make a new stack
//**************************************

tbx_stack_t *tbx_stack_new()
{
    tbx_stack_t *stack;

    tbx_type_malloc_clear(stack, tbx_stack_t, 1);

    return(stack);
}

//**************************************
// tbx_stack_del - this has to be done manually since we have to tell it to remove the data as well.
//**************************************

void tbx_stack_del(tbx_stack_t *stack)
{
    tbx_stack_free(stack, 1);
}

//**************************************
// check_ends - Checks to see if an
//     insert effects top/bottom
//**************************************

int check_ends(tbx_stack_t *stack)
{
    int status;

    status = 0;
    if (stack->curr == stack->top) status = status + MOVE_TOP;
    if (stack->curr == stack->bottom) status = status + MOVE_BOTTOM;

    return(status);
}

//**************************************
// tbx_stack_count - Returns the number of elements in the stack
//**************************************

int tbx_stack_count(tbx_stack_t *stack)
{
    return(stack->n);
}

//**************************************
// get_stack_ele_data - Returns the data associated with a tbx_stack_ele_t structure
//**************************************

void *tbx_stack_ele_get_data(tbx_stack_ele_t *ele)
{
    if (ele == NULL) return(NULL);
    return(ele->data);
}

//**************************************
// set_stack_ele_data - Sets the data associated with a tbx_stack_ele_t structure
//**************************************

void set_stack_ele_data(tbx_stack_ele_t *ele, void *data)
{
    if (ele != NULL) ele->data = data;
}

//***************************************************
//tbx_stack_empty - Removes all stack entries, including any whose data is NULL.
//   If data_also == 1 then the data is also freed.
//***************************************************

void tbx_stack_empty(tbx_stack_t *stack, int data_also)
{
    tbx_stack_ele_t *ele;

    while ((ele = pop_link(stack)) != NULL) {  //** By element, since NULL data isn't the end
        if (data_also == 1) tbx_free(ele->data);
        tbx_free(ele);
    }
}

//***************************************************
//tbx_stack_free - frees a stack.  If data_also == 1 then
//     the data is also freed.
//***************************************************

void tbx_stack_free(tbx_stack_t *stack, int data_also)
{
    tbx_stack_empty(stack, data_also);
    tbx_free(stack);
}

//***************************************************
//  tbx_stack_dup - Pushes all of old's entries onto new in the same order, including any whose data is NULL.  The
//     data is shared, not copied.  old's current element doesn't change.
//***************************************************

void tbx_stack_dup(tbx_stack_t *new, tbx_stack_t *old)
{
    tbx_stack_ele_t *ele;

    for (ele = old->bottom; ele != NULL; ele = ele->up) {
        tbx_stack_push(new, ele->data);
    }
}

//***************************************************
// push_link - push an unlinked element on top of the stack
//***************************************************

void tbx_stack_link_push(tbx_stack_t *stack, tbx_stack_ele_t *ele)
{
    ele->down = stack->top;
    ele->up = NULL;

    if (stack->top == NULL) {
        stack->bottom = ele;
    } else {
        stack->top->up = ele;
    }

    stack->top = ele;
    stack->curr = ele;
    stack->n++;
}


//***************************************************
// push - push an element on top of the stack
//***************************************************

void tbx_stack_push(tbx_stack_t *stack, void *data)
{
    tbx_stack_ele_t *ele;

    tbx_type_malloc(ele, tbx_stack_ele_t, 1);
    ele->data = data;

    tbx_stack_link_push(stack, ele);
}

//***************************************************
// pop_link - Unlinks the top element and returns it, or NULL if the stack
//     is empty.  The new top becomes the current element.
//***************************************************

tbx_stack_ele_t *pop_link(tbx_stack_t *stack)
{
    tbx_stack_move_to_top(stack);

    return(tbx_stack_unlink_current(stack, 0));
}

//***************************************************
// tbx_stack_pop - Pop an element off the TOP of the stack and return its
//     data, or NULL if the stack is empty.  The new top becomes the current
//     element.
//***************************************************

void *tbx_stack_pop(tbx_stack_t *stack)
{
    tbx_stack_ele_t *ele;
    void *data;

    ele = pop_link(stack);
    if (ele == NULL) return(NULL);

    data = ele->data;
    tbx_free(ele);

    return(data);

}

//***************************************************
// tbx_stack_pop_bottom - Pop an element off the BOTTOM of the stack and return
//     its data, or NULL if the stack is empty.  The new bottom becomes the
//     current element.
//***************************************************

void *tbx_stack_pop_bottom(tbx_stack_t *stack)
{
    void *data;

    tbx_stack_move_to_bottom(stack);
    data = tbx_stack_get_current_data(stack);
    tbx_stack_delete_current(stack, 1, 0);

    return(data);

}

//***************************************************
//  tbx_stack_get_current_ptr - Returns a ptr to the current stack element
//***************************************************

tbx_stack_ele_t *tbx_stack_get_current_ptr(tbx_stack_t *stack)
{

    if (stack->curr) {
        return(stack->curr);
    } else {
        return(NULL);
    }
}

//***************************************************
//  tbx_stack_get_current_data - Returns the current elements data
//***************************************************

void *tbx_stack_get_current_data(tbx_stack_t *stack)
{

    if (stack->curr) {
        return(stack->curr->data);
    } else {
        return(NULL);
    }
}

//***************************************************
// move_to_ptr - Moves to the "ptr" element
//***************************************************

int tbx_stack_move_to_ptr(tbx_stack_t *stack, tbx_stack_ele_t *ptr)
{

    stack->curr = ptr;
    return(1);
}

//***************************************************
// move_to_top - Makes the "top" element the
//    current element.
//***************************************************

int tbx_stack_move_to_top(tbx_stack_t *stack)
{

    stack->curr = stack->top;
    return(1);
}


//***************************************************
// move_to_bottom - Makes the "bottom" element the
//    current element.
//***************************************************

int tbx_stack_move_to_bottom(tbx_stack_t *stack)
{

    stack->curr = stack->bottom;
    return(1);
}


//***************************************************
// move_down - Move the pointer "down" to the next element.
//***************************************************

int tbx_stack_move_down(tbx_stack_t *stack)
{

    if (stack->curr) {
        stack->curr = stack->curr->down;
        return(1);
    } else {
        return(0);
    }
}

//***************************************************
// move_up - Moves the pointer "up" to the next element.
//***************************************************

int tbx_stack_move_up(tbx_stack_t *stack)
{

    if (stack->curr) {
        stack->curr = stack->curr->up;
        return(1);
    } else {
        return(0);
    }
}

//***************************************************
// tbx_stack_top_first - Position the stack to the
//      top element and return it.
//***************************************************

void *tbx_stack_top_first(tbx_stack_t *stack)
{
    tbx_stack_move_to_top(stack);
    return(tbx_stack_get_current_data(stack));
}


//***************************************************
// tbx_stack_bottom_first - Position the stack to the
//      last element and return it.
//***************************************************

void *tbx_stack_bottom_first(tbx_stack_t *stack)
{
    tbx_stack_move_to_bottom(stack);
    return(tbx_stack_get_current_data(stack));
}

//***************************************************
// tbx_stack_next_down - Move the pointer down to the
//      next element and return it.
//***************************************************

void *tbx_stack_next_down(tbx_stack_t *stack)
{
    tbx_stack_move_down(stack);
    return(tbx_stack_get_current_data(stack));
}

//***************************************************
// tbx_stack_next_up - Move the pointer up to the
//      next element and return it.
//***************************************************

void *tbx_stack_next_up(tbx_stack_t *stack)
{
    tbx_stack_move_up(stack);
    return(tbx_stack_get_current_data(stack));
}


//***************************************************
// tbx_stack_link_insert_below - Inserts an existing "unlinked"
//      element "below" the current element and makes
//      the new element the current element
//***************************************************

int tbx_stack_link_insert_below(tbx_stack_t *stack, tbx_stack_ele_t *ele)
{
    int move_ends;

    move_ends = check_ends(stack);
    if (stack->curr) {
        stack->n++;

        ele->down = stack->curr->down;
        ele->up = stack->curr;
        if (stack->curr->down) stack->curr->down->up = ele;
        stack->curr->down = ele;

        if ((move_ends == MOVE_TOP) || (move_ends == MOVE_BOTH)) stack->top = stack->curr;
        if ((move_ends == MOVE_BOTTOM) || (move_ends == MOVE_BOTH)) stack->bottom = ele;

        stack->curr = ele;
        return(1);
    } else if (stack->top) {
        log_printf(0, "ERROR: Can't determine position since there's no current element! move_ends=%d\n", move_ends);
        return(0);         // Can't determine position since curr=NULL
    } else {
        tbx_stack_link_push(stack, ele);
        return(1);
    }
}


//***************************************************
// insert_below - Inserts the element "below" the
//    current element and makes the new element the
//    current element
//***************************************************

int tbx_stack_insert_below(tbx_stack_t *stack, void *data)
{
    tbx_stack_ele_t *ele;

    tbx_type_malloc(ele, tbx_stack_ele_t, 1);
    ele->data = data;
    int ret = tbx_stack_link_insert_below(stack, ele);
    if (!ret)
        tbx_free(ele);
    return ret;
}


//***************************************************
// insert_link_above - Inserts the unlinked element
//    "above" the current element.
//***************************************************

int tbx_stack_link_insert_above(tbx_stack_t *stack, tbx_stack_ele_t *ele)
{
    int move_ends;

    move_ends = check_ends(stack);

    if (stack->curr) {
        stack->n++;

        ele->down = stack->curr;
        ele->up = stack->curr->up;
        if (stack->curr->up) stack->curr->up->down = ele;
        stack->curr->up = ele;

        if ((move_ends == MOVE_TOP) || (move_ends == MOVE_BOTH)) stack->top = ele;
        if ((move_ends == MOVE_BOTTOM) || (move_ends == MOVE_BOTH)) stack->bottom = stack->curr;

        stack->curr = ele;
        return(1);
    } else if (stack->top) {
        log_printf(0, "ERROR: Can't determine position since there's no current element! move_ends=%d\n", move_ends);
        return(0);         // Can't determine position since curr=NULL
    } else {
        tbx_stack_link_push(stack, ele);
        return(1);
    }
}

//***************************************************
// insert_above - Inserts the element "above" the
//    current element.
//***************************************************

int tbx_stack_insert_above(tbx_stack_t *stack, void *data)
{
    tbx_stack_ele_t *ele;

    tbx_type_malloc(ele, tbx_stack_ele_t, 1);
    ele->data = data;
    int ret = tbx_stack_link_insert_above(stack, ele);
    if (!ret)
        tbx_free(ele);
    return ret;
}


//***************************************************
// stack_unlink_current - Unblinks the current node and
//     returns the unlinked stack element or NULL.
//***************************************************

tbx_stack_ele_t *tbx_stack_unlink_current(tbx_stack_t *stack, int mv_up)
{
    tbx_stack_ele_t *ele, *up, *down;
    int move_ends;

    move_ends = check_ends(stack);

    ele = stack->curr;
    if (ele) {
        stack->n--;

        up = ele->up;
        down = ele->down;
        if (up) up->down = down;
        if (down) down->up = up;
        if (mv_up) {
            stack->curr = up;
        } else {
            stack->curr = down;
        }

        if ((move_ends == MOVE_TOP) || (move_ends == MOVE_BOTH)) stack->top = down;
        if ((move_ends == MOVE_BOTTOM) || (move_ends == MOVE_BOTH)) stack->bottom = up;

        return(ele);
    } else {
        return(NULL);
    }
}


//***************************************************
// delete_current - Deletes the current node and
//     frees the data if requested(data_also=1).
//     The pointer is repositioned above (mv_up=1) or
//     below (mv_up=0) the deleted element.
//***************************************************

int tbx_stack_delete_current(tbx_stack_t *stack, int mv_up, int data_also)
{
    tbx_stack_ele_t *ele = tbx_stack_unlink_current(stack, mv_up);

    if (ele != NULL) {
        if (data_also) tbx_free(ele->data);
        tbx_free(ele);
        return(1);
    } else {
        return(0);
    }
}

