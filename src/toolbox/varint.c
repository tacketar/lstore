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

#include <inttypes.h>
#include <string.h>
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>

#include "tbx/varint.h"

#define I64T "%" PRId64    //int64_t
#define U64T "%" PRIu64    //uint64_t


#define VARINT_MAX 10   //** Most bytes a 64 bit value needs

//*******************************************************************************
//  varint_encode - Encodes an integer using base 128 varints.
//     The number of bytes used is returned.  The buffer should be at least
//     VARINT_MAX(10) bytes.
//*******************************************************************************

static int varint_encode(uint64_t value, uint8_t *buffer)
{
    int i;

    for (i=0; value > 0x7F; i++) {
        buffer[i] = (value & 0x7F) | 0x80;  //** Bit 8 flags that more bytes follow
        value >>= 7;
    }
    buffer[i] = value;

    return(i+1);
}

//*******************************************************************************
//  varint_decode - Decodes an integer using base 128 varints.
//     The number of bytes used from the buffer is returned.  If the number is
//     cut off or doesn't fit in 64 bits -1 is returned and the value is 0.
//*******************************************************************************

static int varint_decode(uint8_t *buffer, int bufsize, uint64_t *value)
{
    uint64_t v;
    int i;

    *value = 0;
    v = 0;
    for (i=0; (i<bufsize) && (i<VARINT_MAX); i++) {
        if ((i == (VARINT_MAX-1)) && (buffer[i] > 1)) return(-1);  //** Only 1 bit is left for the last byte
        v |= (uint64_t)(buffer[i] & 0x7F) << (7*i);
        if ((buffer[i] & 0x80) == 0) {  //** Last byte
            *value = v;
            return(i+1);
        }
    }

    return(-1);
}

//*******************************************************************************
//  tbx_zigzag_encode - Uses zigzag encoding to store the integer.
//     The number of bytes used is returned.  The buffer should be at least 10 bytes.
//*******************************************************************************

int tbx_zigzag_encode(int64_t value, uint8_t *buffer)
{
    uint64_t zz;

    //** The math is unsigned because doubling a large value doesn't fit in an int64_t
    zz = (uint64_t)value << 1;
    if (value < 0) zz = ~zz;

    return(varint_encode(zz, buffer));
}

//*******************************************************************************
// tbx_zigzag_decode - Decodes the zigzagged number.
//     The number of bytes used from the buffer is returned.  If the number is
//     cut off or doesn't fit in 64 bits -1 is returned and the value is 0.
//*******************************************************************************

int tbx_zigzag_decode(uint8_t *buffer, int bufsize, int64_t *value)
{
    uint64_t zz;
    int n;

    n = varint_decode(buffer, bufsize, &zz);

    *value = (zz & 1) ? (int64_t)~(zz >> 1) : (int64_t)(zz >> 1);

    return(n);
}


//*******************************************************************************
// varint_test - Test routine
//*******************************************************************************

int tbx_varint_test()
{
    int i, j, k, bytes, dbytes;
    int asize = 18;
    uint64_t varray[] = {0, 1, 127, 128, 129, 16383, 16384, 16385, 2097151, 2097152, 2097153, 2348298882212802647,
                         4611686018427387903, 4611686018427387904, 9223372036854775807, 9223372036854775808ULL, 9223372036854775809ULL, UINT64_MAX};
    int      nbytes[] = {1, 1,   1,   2,   2,     2,     3,     3,       3,       4,       4,                   9,
                           9, 9, 9, 10, 10, 10};

    uint64_t result;
    int64_t zz_value, zz_result;
    unsigned char buffer[20];

    for (i=0; i< asize; i++) {
        memset(buffer, 0, sizeof(buffer));
        bytes = varint_encode(varray[i], buffer);
        if (bytes != nbytes[i]) {
            printf("VARINT ENCODE Bytes used mismatch value=" U64T " used=%d should be=%d\n", varray[i], bytes, nbytes[i]);
            abort();
        }

        bytes = varint_decode(buffer, 20, &result);
//printf("v=" U64T " r=" U64T "\n", varray[i], result);
        if (bytes != nbytes[i]) {
            printf("VARINT DECODE Bytes used mismatch value=" U64T " used=%d should be=%d\n", varray[i], bytes, nbytes[i]);
            abort();
        }

        if (result != varray[i]) {
            printf("VARINT DECODE incorrect value=" U64T " should be=" U64T "\n", result, varray[i]);
            abort();
        }

        for (j=-1; j<2; j += 2) {
            memset(buffer, 0, sizeof(buffer));
            zz_value = j * varray[i];
            bytes = tbx_zigzag_encode(zz_value, buffer);

            dbytes = tbx_zigzag_decode(buffer, 20, &zz_result);
            printf("v=" I64T " r=" I64T "\n", zz_value, zz_result);
            if (bytes != dbytes) {
                printf("ZIGZAG DECODE Bytes used mismatch value=" I64T " used=%d should be=%d\n", zz_value, bytes, dbytes);
                abort();
            }

            if (zz_result != zz_value) {
                printf("ZIGZAG DECODE incorrect value=" I64T " should be=" I64T "\n", zz_result, zz_value);
                abort();
            }

            //** Cut it off everywhere.  It should fail and clear the value
            for (k=0; k<bytes; k++) {
                zz_result = 12345;
                dbytes = tbx_zigzag_decode(buffer, k, &zz_result);
                if ((dbytes != -1) || (zz_result != 0)) {
                    printf("ZIGZAG DECODE accepted a cut off number! value=" I64T " size=%d of %d used=%d result=" I64T "\n", zz_value, k, bytes, dbytes, zz_result);
                    abort();
                }
            }
        }
    }

    //** The smallest zigzag value
    bytes = tbx_zigzag_encode(INT64_MIN, buffer);
    dbytes = tbx_zigzag_decode(buffer, 20, &zz_result);
    if ((bytes != 10) || (dbytes != 10) || (zz_result != INT64_MIN)) {
        printf("ZIGZAG incorrect value=" I64T " should be=" I64T " encoded=%d decoded=%d\n", zz_result, INT64_MIN, bytes, dbytes);
        abort();
    }

    //** Numbers that don't fit in 64 bits.  The 1st ends on byte 11 and the 2nd has too many bits in byte 10
    for (i=0; i<2; i++) {
        memset(buffer, 0x80, sizeof(buffer));
        buffer[(i == 0) ? 10 : 9] = (i == 0) ? 1 : 2;
        zz_result = 12345;
        dbytes = tbx_zigzag_decode(buffer, 20, &zz_result);
        if ((dbytes != -1) || (zz_result != 0)) {
            printf("ZIGZAG DECODE accepted a number over 64 bits! i=%d used=%d result=" I64T "\n", i, dbytes, zz_result);
            abort();
        }
    }

    printf("RESULT: PASSED\n");
    return(0);
}

