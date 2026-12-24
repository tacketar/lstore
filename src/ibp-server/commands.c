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

#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include "ibp_server.h"
#include <tbx/log.h>
#include <tbx/append_printf.h>
#include <tbx/type_malloc.h>
#include <tbx/string_token.h>

//***************************************************************************
// generate_command_acl - Fills in the command ACL list for a new connection
//***************************************************************************

void generate_command_acl(char *peer_name, int *acl)
{
    int i;
    command_t *command;

    log_printf(15, "generate_command_acl: peer_name=%s\n", peer_name);

    for (i = 0; i < COMMAND_TABLE_MAX + 1; i++) {
        command = &(global_config->command[i]);
        if (command->used == 1) {
            acl[i] = subnet_list_validate(command->subnet, peer_name);
        } else {
            acl[i] = 0;
        }
    }
}


//*************************************************************************
// add_command - Adds a command to the vec table
//  If a collision occurs with a command occurs the program aborts.
//  The ACL is the command's [access_control] entry.  Without one internal_*
//  commands are local only and all others use the default ACL.
//*************************************************************************

void add_command(int cmd, const char *cmd_keyword, tbx_inip_file_t *kf,
                 void (*load_config) (tbx_inip_file_t *keyfile),
                 void (*init) (void),
                 void (*destroy) (void),
                 int (*print_cmd) (char *buffer, int *used, int nbytes),
                 int (*parse) (ibp_task_t *task, char **bstate),
                 int (*execute) (ibp_task_t *task))
{

    char *list;

    if ((cmd < 0) || (cmd > COMMAND_TABLE_MAX)) {
        printf("add_command: Invalid commands slot. Requested %d.  Should be between 0 and %d\n",
               cmd, COMMAND_TABLE_MAX);
        fflush(stdout);
        abort();
    }

    command_t *command = &(global_config->command[cmd]);

    //** check for a collision
    if (command->used != 0) {
        printf("add_command: Command collision for slot %d!\n", cmd);
        fflush(stdout);
        abort();
    }
    //*** Ok now install it in the table ***
    command->used = 1;
    strncpy(command->name, cmd_keyword, sizeof(command->name));
    command->name[sizeof(command->name) - 1] = '\0';
    command->command = cmd;
    command->load_config = load_config;
    command->init = init;
    command->destroy = destroy;
    command->print = print_cmd;
    command->read = parse;
    command->execute = execute;
    command->acl = tbx_inip_get_string(kf, "access_control", cmd_keyword, NULL);

    //** The internal commands manage the depot itself so they're local only unless the config says otherwise
    if ((command->acl == NULL) && (strncmp(cmd_keyword, "internal_", 9) == 0)) {
        log_printf(0, "add_command: Using the local ACL for command %s!\n", cmd_keyword);
        command->acl = tbx_stk_strdup("local");
    }

    //*** Load the ip table filter ***
    list = command->acl;
    if (list == NULL) {
        log_printf(0, "add_command: Using default ACL for command %s!\n", cmd_keyword);
        list = global_config->server.default_acl;
        if (list == NULL) {
            log_printf(0, "add_command: No default access_control flag found!\n");
            abort();
        }
    }
//log_printf(15, "add_command: initial acl=%s\n", list[0]);

    command->subnet = new_subnet_list(list);

    //** Lastly load the config
    if (load_config != NULL)
        command->load_config(kf);
}

//*************************************************************************
// check_command_acl_keys - Stops the depot if [access_control] has a key
//    that's neither default nor a command's name, a key given more than
//    once, or the config has more than one [access_control] group.  Only
//    the last group and a key's last value would be used.  The commands
//    have to be installed first.
//*************************************************************************

void check_command_acl_keys(tbx_inip_file_t *kf)
{
    tbx_inip_group_t *g;
    tbx_inip_element_t *ele, *prev;
    char *key;
    int i, nbad, ngroups;

    ngroups = tbx_inip_group_name_count(kf, "access_control");
    if (ngroups > 1) {
        log_printf(0, "check_command_acl_keys: The config has %d [access_control] groups.  Only 1 is allowed!\n", ngroups);
        fprintf(stderr, "check_command_acl_keys: The config has %d [access_control] groups.  Only 1 is allowed!\n", ngroups);
        fflush(stderr);
        tbx_log_flush();
        abort();
    }

    g = tbx_inip_group_find(kf, "access_control");
    if (g == NULL) return;

    nbad = 0;
    for (ele = tbx_inip_ele_first(g); ele != NULL; ele = tbx_inip_ele_next(ele)) {
        key = tbx_inip_ele_get_key(ele);
        if (key == NULL) continue;

        //** A key given more than once is reported at its 1st appearance only
        if (tbx_inip_key_count(g, key) > 1) {
            for (prev = tbx_inip_ele_first(g); prev != ele; prev = tbx_inip_ele_next(prev)) {
                if ((tbx_inip_ele_get_key(prev) != NULL) && (strcmp(tbx_inip_ele_get_key(prev), key) == 0)) break;
            }
            if (prev == ele) {
                log_printf(0, "check_command_acl_keys: [access_control] key %s is given %d times!\n", key, tbx_inip_key_count(g, key));
                fprintf(stderr, "check_command_acl_keys: [access_control] key %s is given %d times!\n", key, tbx_inip_key_count(g, key));
                nbad++;
            }
            continue;
        }

        if (strcmp(key, "default") == 0) continue;
        for (i = 0; i <= COMMAND_TABLE_MAX; i++) {
            if ((global_config->command[i].used == 1) && (strcmp(global_config->command[i].name, key) == 0)) break;
        }
        if (i > COMMAND_TABLE_MAX) {
            log_printf(0, "check_command_acl_keys: [access_control] key %s isn't a command name!\n", key);
            fprintf(stderr, "check_command_acl_keys: [access_control] key %s isn't a command name!\n", key);
            nbad++;
        }
    }

    if (nbad > 0) {
        fprintf(stderr, "check_command_acl_keys: %d bad [access_control] keys.  Use each once: default or one of the command names:", nbad);
        for (i = 0; i <= COMMAND_TABLE_MAX; i++) {
            if (global_config->command[i].used == 1) fprintf(stderr, " %s", global_config->command[i].name);
        }
        fprintf(stderr, "\n");
        fflush(stderr);
        tbx_log_flush();
        abort();
    }
}

//*************************************************************************
//  print_command_config - Prints the config for all commands.  A key shared
//    by several commands is printed once.
//*************************************************************************

int print_command_config(char *buffer, int *used, int nbytes)
{

    int i, j;
    command_t *cmd;

    for (i = 0; i <= COMMAND_TABLE_MAX; i++) {
        cmd = &(global_config->command[i]);
        if (cmd->used == 1) {
            if (cmd->print != NULL) {
                cmd->print(buffer, used, nbytes);
                tbx_append_printf(buffer, used, nbytes, "\n");
            }
        }
    }

    //** Now print the access_control information
    tbx_append_printf(buffer, used, nbytes, "\n");
    tbx_append_printf(buffer, used, nbytes, "[access_control]\n");
    if (global_config->server.default_acl != NULL) {
        tbx_append_printf(buffer, used, nbytes, "default = %s\n",
                          global_config->server.default_acl);
    }

    for (i = 0; i <= COMMAND_TABLE_MAX; i++) {
        cmd = &(global_config->command[i]);
        if (cmd->used == 1) {
//log_printf(15, "print_command_config: cmd=%s\n", cmd->name);
            if (cmd->acl != NULL) {
                for (j = 0; j < i; j++) {   //** Skip a key already printed for another command
                    if ((global_config->command[j].used == 1) && (global_config->command[j].acl != NULL) &&
                        (strcmp(global_config->command[j].name, cmd->name) == 0)) break;
                }
                if (j == i) tbx_append_printf(buffer, used, nbytes, "%s = %s\n", cmd->name, cmd->acl);
            }
        }
    }

    i = tbx_append_printf(buffer, used, nbytes, "\n");
    return (i);
}

//*************************************************************************
// initialize_commands - Executes each commands init routine
//*************************************************************************

void initialize_commands()
{
    int i;
    command_t *cmd;

    for (i = 0; i <= COMMAND_TABLE_MAX; i++) {
        cmd = &(global_config->command[i]);
        if (cmd->used == 1) {
            if (cmd->init != NULL)
                cmd->init();
        }
    }
}


//*************************************************************************
// destroy_commands - Executes each commands destroy routine
//*************************************************************************

void destroy_commands()
{
    int i;
    command_t *cmd;

    for (i = 0; i <= COMMAND_TABLE_MAX; i++) {
        cmd = &(global_config->command[i]);
        if (cmd->used == 1) {
            if (cmd->destroy != NULL)
                cmd->destroy();
            if (cmd->acl != NULL)
                tbx_free(cmd->acl);
            destroy_subnet_list(cmd->subnet);
        }
    }
}
