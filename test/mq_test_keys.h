//** Throwaway encryption keys for the MQ portal tests (mq_test and mqs_test).
//** The portals encrypt their sockets, so the server needs a CURVE key pair and the client needs the server's public
//** key, each looked up by address in $LIO_KEY_PREFIX/authorized_keys and $LIO_KEY_PREFIX/known_hosts.
//** mq_test_keys_create() makes a new pair in a private temp directory (under $TMPDIR or /tmp) and points this process
//** at it with LIO_KEY_PREFIX, so the tests don't need entries in ~/.lio or /etc/lio.  It exits on failure.
//** mq_test_keys_destroy() removes the directory and frees the name.

#ifndef MQ_TEST_KEYS_H
#define MQ_TEST_KEYS_H

char *mq_test_keys_create(const char *server_host, const char *client_host);
void mq_test_keys_destroy(char *dir);

#endif
