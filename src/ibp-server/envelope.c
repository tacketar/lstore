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

#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include "envelope.h"

//****************************************************************
// envelope_clear - Clears/initializes an envelope
//****************************************************************

void envelope_clear(envelope_t *env)
{
    memset(env, 0, sizeof(envelope_t));
}

//****************************************************************
// envelope_parse - Parses an envelope
//****************************************************************

int envelope_parse(envelope_t *env, const unsigned char *buffer)
{
    memcpy(&(env->cmd), &(buffer[0]), 4);
    env->size = (uint32_t)buffer[4] | ((uint32_t)buffer[5] << 8) | ((uint32_t)buffer[6] << 16) | ((uint32_t)buffer[7] << 24);

    return (0);
}

//****************************************************************
// envelope_encode - Encodes an envelope
//****************************************************************

void envelope_encode(const envelope_t *env, unsigned char *buffer)
{
    uint32_t val;

    memcpy(&(buffer[0]), &(env->cmd), 4);

    val = env->size;
    buffer[4] = val % 256;
    val = val >> 8;
    buffer[5] = val % 256;
    val = val >> 8;
    buffer[6] = val % 256;
    val = val >> 8;
    buffer[7] = val;
}


//****************************************************************
// envelope manipulation functions
//****************************************************************

uint32_t envelope_get_size(envelope_t *env)
{
    return (env->size);
}

void envelope_set_size(envelope_t *env, uint32_t size)
{
    env->size = size;
}

env_command_t envelope_get_command(envelope_t *env)
{
    return (env->cmd);
}

void envelope_set_command(envelope_t *env, env_command_t cmd)
{
    env->cmd = cmd;
}

void envelope_set(envelope_t *env, const env_command_t cmd, uint32_t size)
{
    env->cmd = cmd;
    env->size = size;
}

void envelope_get(envelope_t *env, env_command_t *cmd, uint32_t *size)
{
    *cmd = env->cmd;
    *size = env->size;
}

void set_env_command(env_command_t *cmd, int b0, int b1, int b2, int b3)
{
    cmd->u32.byte[0] = b0;
    cmd->u32.byte[1] = b1;
    cmd->u32.byte[2] = b2;
    cmd->u32.byte[3] = b3;
}

void set_env_command_uint32(env_command_t *cmd, uint32_t val)
{
    cmd->u32.byte[0] = val % 256;
    val = val >> 8;
    cmd->u32.byte[1] = val % 256;
    val = val >> 8;
    cmd->u32.byte[2] = val % 256;
    val = val >> 8;
    cmd->u32.byte[3] = val;
}

uint32_t get_env_command_uint32(env_command_t *cmd)
{
    return ((uint32_t)cmd->u32.byte[0] | ((uint32_t)cmd->u32.byte[1] << 8) | ((uint32_t)cmd->u32.byte[2] << 16) |
            ((uint32_t)cmd->u32.byte[3] << 24));
}

