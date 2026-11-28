/* Prints its uid (expect nobody=65534 when the worker runs as root), shows any restored checkpoint,
 * then writes $OSN_CHECKPOINT_DIR/state three times using the temp-file + rename() pattern. */
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
int main(void){ const char *d = getenv("OSN_CHECKPOINT_DIR"); char p[512], t[512], line[128];
  printf("uid=%d cwd-job-dir ok\n", (int)getuid());
  if (!d) { puts("no OSN_CHECKPOINT_DIR!"); return 1; }
  snprintf(p, 512, "%s/state", d); snprintf(t, 512, "%s/state.tmp", d);
  FILE *r = fopen(p, "r"); if (r) { if (fgets(line, 128, r)) printf("restored: %s", line); fclose(r); }
  fflush(stdout);
  for (int i = 1; i <= 3; i++) { FILE *f = fopen(t, "w"); fprintf(f, "step %d\n", i); fclose(f);
    rename(t, p); printf("wrote %d\n", i); fflush(stdout); usleep(700000); }
  return 0; }
