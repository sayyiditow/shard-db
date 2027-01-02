/* For the targets that link util.c alone: util.c opens files through
   slottab.c, which logs. */
#include "log.h"

void log_msg_sub(int level, const char *subsystem, const char *fmt, ...) {
    (void)level; (void)subsystem; (void)fmt;
}
