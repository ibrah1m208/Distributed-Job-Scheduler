/* Tries to grab 256 MB. With -ram 64 the RLIMIT_AS limit makes malloc fail (Linux). */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
int main(void){ size_t n = 256u << 20; char *p = malloc(n);
  if (!p) { puts("hog: malloc failed (memory limit works)"); return 2; }
  memset(p, 1, n); puts("hog: got 256MB (NO memory limit!)"); return 0; }
