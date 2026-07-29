/*
 * pipe output driver. This file is part of Shairport.
 * Copyright (c) James Laird 2013
 * All rights reserved.
 *
 * Modifications for audio synchronisation
 * and related work, copyright (c) Mike Brady 2014
 * All rights reserved.
 *
 * Permission is hereby granted, free of charge, to any person
 * obtaining a copy of this software and associated documentation
 * files (the "Software"), to deal in the Software without
 * restriction, including without limitation the rights to use,
 * copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the
 * Software is furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be
 * included in all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
 * EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES
 * OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
 * NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT
 * HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY,
 * WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR
 * OTHER DEALINGS IN THE SOFTWARE.
 */

#include "audio.h"
#include "common.h"
#include <errno.h>
#include <fcntl.h>
#include <memory.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

static int fd = -1;
static uint64_t last_reader_missing_report = 0;
static uint64_t last_reader_stalled_report = 0;

char *pipename = NULL;
char *default_pipe_name = "/tmp/shairport-sync-audio";

// The pipe is opened non-blocking so that a slow or stopped reader can not block the
// player thread. A missing reader is not an error -- play() will retry the open when
// a reader returns.
static int open_pipe_for_writing(void) {
  int new_fd = try_to_open_pipe_for_writing(pipename);
  if (new_fd >= 0) {
    int flags = fcntl(new_fd, F_GETFL);
    if ((flags == -1) || (fcntl(new_fd, F_SETFL, flags | O_NONBLOCK) == -1)) {
      char errorstring[1024];
      strerror_r(errno, (char *)errorstring, sizeof(errorstring));
      debug(1, "audio pipe: error %d (\"%s\") setting non-blocking mode on \"%s\".", errno,
            (char *)errorstring, pipename);
      close(new_fd);
      new_fd = -1;
    }
  }
  return new_fd;
}

static void close_pipe(void) {
  if (fd >= 0)
    close(fd);
  fd = -1;
}

static void start(__attribute__((unused)) int sample_rate,
                  __attribute__((unused)) int sample_format) {

  // this will leave fd as -1 if a reader hasn't been attached to the pipe
  // we check that it's not a "real" error though. From the "man 2 open" page:
  // "ENXIO  O_NONBLOCK | O_WRONLY is set, the named file is a FIFO, and no process has the FIFO
  // open for reading."

  // Keep an existing writer open across play sessions. Apart from avoiding a
  // descriptor leak, this preserves the long-lived FIFO connection expected by
  // existing readers.
  if (fd == -1)
    fd = open_pipe_for_writing();
  // we check that it's not a "real" error. From the "man 2 open" page:
  // "ENXIO  O_NONBLOCK | O_WRONLY is set, the named file is a FIFO, and no process has the FIFO
  // open for reading." Which is okay.
  if ((fd == -1) && (errno != ENXIO)) {
    char errorstring[1024];
    strerror_r(errno, (char *)errorstring, sizeof(errorstring));
    debug(1, "audio_pipe start -- error %d (\"%s\") opening pipe: \"%s\".", errno,
          (char *)errorstring, pipename);
    warn("can not open audio pipe -- error %d (\"%s\") opening pipe: \"%s\".", errno,
         (char *)errorstring, pipename);
  }
}

static int play(void *buf, int samples, __attribute__((unused)) int sample_type,
                __attribute__((unused)) uint32_t timestamp,
                __attribute__((unused)) uint64_t playtime) {
  // if the file is not open, try to open it.
  char errorstring[1024];
  if (fd == -1) {
    fd = open_pipe_for_writing();
  }

  if (fd == -1) {
    uint64_t now = get_absolute_time_in_ns();
    if ((last_reader_missing_report == 0) ||
        ((now - last_reader_missing_report) >= 5000000000)) {
      debug(1, "audio pipe \"%s\": no reader is attached -- discarding audio.", pipename);
      last_reader_missing_report = now;
    }
    return 0;
  }

  // The reader may go away during a track skip. SIGPIPE is ignored globally, so
  // write() reports EPIPE instead. Close this stale descriptor so the next call can
  // attach to a replacement reader.
  ssize_t rc = write(fd, buf, (size_t)samples * 4);
  if (rc < 0) {
    if (errno == EPIPE) {
      debug(1, "audio pipe \"%s\": reader detached (EPIPE); will reconnect.", pipename);
      close_pipe();
    } else if ((errno == EAGAIN) || (errno == EWOULDBLOCK)) {
      uint64_t now = get_absolute_time_in_ns();
      if ((last_reader_stalled_report == 0) ||
          ((now - last_reader_stalled_report) >= 1000000000)) {
        debug(1, "audio pipe \"%s\": reader is not draining; dropping audio to keep playback live.",
              pipename);
        last_reader_stalled_report = now;
      }
    } else if (errno != EINTR) {
      strerror_r(errno, (char *)errorstring, 1024);
      debug(1, "audio_pip play: error %d writing to the pipe named \"%s\": \"%s\".", errno,
            pipename, errorstring);
      close_pipe();
    }
  } else if (rc != (ssize_t)((size_t)samples * 4)) {
    debug(1, "audio pipe \"%s\": short write of %zd of %zu bytes; dropping the remainder.",
          pipename, rc, (size_t)samples * 4);
  }
  return 0;
}

static void stop(void) {
  // Don't close the pipe just because a play session has stopped.
}

static int init(int argc, char **argv) {
  //  debug(1, "pipe init");
  //  const char *str;
  //  int value;
  //  double dvalue;

  // set up default values first

  config.audio_backend_buffer_desired_length = 1.0;
  config.audio_backend_latency_offset = 0;

  // do the "general" audio  options. Note, these options are in the "general" stanza!
  parse_general_audio_options();

  if (config.cfg != NULL) {
    /* Get the Output Pipename. */
    const char *str;
    if (config_lookup_string(config.cfg, "pipe.name", &str)) {
      pipename = (char *)str;
    }
  }

  if (argc > 1)
    die("too many command-line arguments to pipe");

  if (argc == 1)
    pipename = argv[0]; // command line argument has priority

  if ((pipename) && (strcasecmp(pipename, "STDOUT") == 0))
    die("Can't use \"pipe\" backend for STDOUT. Use the \"stdout\" backend instead.");

  if (pipename == NULL)
    pipename = default_pipe_name; // if none specified

  // here, create the pipe
  mode_t oldumask = umask(000);
  if (mkfifo(pipename, 0666) && errno != EEXIST)
    die("Could not create audio pipe \"%s\"", pipename);
  umask(oldumask);

  debug(1, "audio pipe name is \"%s\"", pipename);

  return 0;
}

static void deinit(void) {
  close_pipe();
}

static void help(void) {
  printf("    Provide the pipe's pathname. The default is \"%s\".\n", default_pipe_name);
}

audio_output audio_pipe = {.name = "pipe",
                           .help = &help,
                           .init = &init,
                           .deinit = &deinit,
                           .prepare = NULL,
                           .start = &start,
                           .stop = &stop,
                           .is_running = NULL,
                           .flush = NULL,
                           .delay = NULL,
                           .stats = NULL,
                           .play = &play,
                           .volume = NULL,
                           .parameters = NULL,
                           .mute = NULL};
