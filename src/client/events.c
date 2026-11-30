
#include "client/events.h"

#include <stdio.h>

void events_print(const char *data, size_t len)
{
    if (!data || !len)
        return;

    fwrite(data, 1, len, stdout);

    if (data[len - 1] != '\n')
        putchar('\n');

    fflush(stdout);
}
