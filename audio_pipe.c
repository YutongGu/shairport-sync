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
static unsigned int bytes_per_frame = 0;

// Do not block the player thread on a slow FIFO reader, but retain a short
// burst of unwritten PCM. At 44.1 kHz stereo s16 this holds about 370 ms.
#define PENDING_AUDIO_CAPACITY (64 * 1024)
#define PENDING_AUDIO_HIGH_WATER (PENDING_AUDIO_CAPACITY * 3 / 4)
#define PENDING_AUDIO_RECOVERY_REPORT_NS (1000000000ULL)
static uint8_t pending_audio[PENDING_AUDIO_CAPACITY];
static size_t pending_audio_head = 0;
static size_t pending_audio_size = 0;
static uint64_t pending_audio_started_at = 0;
static size_t pending_audio_peak = 0;
static uint64_t pending_audio_queued = 0;
static uint64_t pending_audio_retried = 0;
static uint64_t pending_audio_dropped = 0;
static uint64_t pending_audio_eagain_count = 0;
static int pending_audio_high_water_reported = 0;
static int pending_audio_overflow_reported = 0;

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

static void reset_pending_audio_telemetry(void) {
  pending_audio_started_at = 0;
  pending_audio_peak = 0;
  pending_audio_queued = 0;
  pending_audio_retried = 0;
  pending_audio_dropped = 0;
  pending_audio_eagain_count = 0;
  pending_audio_high_water_reported = 0;
  pending_audio_overflow_reported = 0;
}

static void clear_pending_audio(void) {
  pending_audio_head = 0;
  pending_audio_size = 0;
  reset_pending_audio_telemetry();
}

static void consume_pending_audio(size_t bytes) {
  pending_audio_head = (pending_audio_head + bytes) % PENDING_AUDIO_CAPACITY;
  pending_audio_size -= bytes;
  if (pending_audio_size == 0)
    pending_audio_head = 0;
}

static void report_pending_recovery(void) {
  if (pending_audio_started_at == 0)
    return;

  uint64_t now = get_absolute_time_in_ns();
  uint64_t duration = now - pending_audio_started_at;
  if (duration >= PENDING_AUDIO_RECOVERY_REPORT_NS) {
    debug(1,
          "audio pipe \"%s\": queue recovered after %.3fs "
          "(peak=%zu/%d B queued=%llu B retried=%llu B eagain=%llu dropped=%llu B).",
          pipename, 1.0 * duration / 1000000000, pending_audio_peak, PENDING_AUDIO_CAPACITY,
          (unsigned long long)pending_audio_queued,
          (unsigned long long)pending_audio_retried,
          (unsigned long long)pending_audio_eagain_count,
          (unsigned long long)pending_audio_dropped);
  }
  reset_pending_audio_telemetry();
}

// When the queue is full, keep the newest audio. Replaying old PCM after a
// long reader pause would add latency rather than keep a live stream live.
static void enqueue_pending_audio(const uint8_t *data, size_t bytes) {
  if (bytes == 0)
    return;

  if (pending_audio_size == 0 && pending_audio_started_at == 0)
    pending_audio_started_at = get_absolute_time_in_ns();

  pending_audio_queued += bytes;
  size_t dropped = 0;
  if (bytes >= PENDING_AUDIO_CAPACITY) {
    dropped = pending_audio_size + bytes - PENDING_AUDIO_CAPACITY;
    data += bytes - PENDING_AUDIO_CAPACITY;
    bytes = PENDING_AUDIO_CAPACITY;
    pending_audio_head = 0;
    pending_audio_size = 0;
  } else if (pending_audio_size + bytes > PENDING_AUDIO_CAPACITY) {
    dropped = pending_audio_size + bytes - PENDING_AUDIO_CAPACITY;
    consume_pending_audio(dropped);
  }

  size_t tail = (pending_audio_head + pending_audio_size) % PENDING_AUDIO_CAPACITY;
  size_t first = PENDING_AUDIO_CAPACITY - tail;
  if (first > bytes)
    first = bytes;
  memcpy(&pending_audio[tail], data, first);
  if (bytes > first)
    memcpy(pending_audio, data + first, bytes - first);
  pending_audio_size += bytes;

  if (pending_audio_size > pending_audio_peak)
    pending_audio_peak = pending_audio_size;
  if (!pending_audio_high_water_reported && pending_audio_size >= PENDING_AUDIO_HIGH_WATER) {
    warn("audio pipe \"%s\": backpressure high-water reached "
         "(pending=%zu/%d B, eagain=%llu).",
         pipename, pending_audio_size, PENDING_AUDIO_CAPACITY,
         (unsigned long long)pending_audio_eagain_count);
    pending_audio_high_water_reported = 1;
  }

  if (dropped > 0) {
    pending_audio_dropped += dropped;
    if (!pending_audio_overflow_reported) {
      warn("audio pipe \"%s\": queue overflow; dropped %zu oldest bytes "
           "(pending=%zu/%d B, total_dropped=%llu B).",
           pipename, dropped, pending_audio_size, PENDING_AUDIO_CAPACITY,
           (unsigned long long)pending_audio_dropped);
      pending_audio_overflow_reported = 1;
    }
  }
}

typedef enum {
  pipe_write_drained,
  pipe_write_stalled,
  pipe_write_detached,
  pipe_write_error
} pipe_write_result;

static pipe_write_result flush_pending_audio(void) {
  char errorstring[1024];
  while (pending_audio_size > 0) {
    size_t contiguous = PENDING_AUDIO_CAPACITY - pending_audio_head;
    if (contiguous > pending_audio_size)
      contiguous = pending_audio_size;

    ssize_t rc = write(fd, &pending_audio[pending_audio_head], contiguous);
    if (rc > 0) {
      consume_pending_audio((size_t)rc);
      pending_audio_retried += (size_t)rc;
      continue;
    }
    if (rc == 0 || errno == EAGAIN || errno == EWOULDBLOCK) {
      ++pending_audio_eagain_count;
      return pipe_write_stalled;
    }
    if (errno == EINTR)
      continue;
    if (errno == EPIPE) {
      debug(1, "audio pipe \"%s\": reader detached (EPIPE); will reconnect.", pipename);
      close_pipe();
      clear_pending_audio();
      return pipe_write_detached;
    }

    strerror_r(errno, errorstring, sizeof(errorstring));
    debug(1, "audio_pipe play: error %d writing to the pipe named \"%s\": \"%s\".", errno,
          pipename, errorstring);
    close_pipe();
    clear_pending_audio();
    return pipe_write_error;
  }
  report_pending_recovery();
  return pipe_write_drained;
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
  clear_pending_audio();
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
    clear_pending_audio();
    uint64_t now = get_absolute_time_in_ns();
    if ((last_reader_missing_report == 0) ||
        ((now - last_reader_missing_report) >= 5000000000)) {
      debug(1, "audio pipe \"%s\": no reader is attached -- discarding audio.", pipename);
      last_reader_missing_report = now;
    }
    return 0;
  }

  // Drain retained audio before accepting a newer block. If the reader is
  // still stalled, enqueue the new block and return immediately to the player.
  pipe_write_result pending_result = flush_pending_audio();
  if (pending_result == pipe_write_detached || pending_result == pipe_write_error)
    return 0;
  if (pending_result == pipe_write_stalled) {
    enqueue_pending_audio((const uint8_t *)buf, (size_t)samples * bytes_per_frame);
    return 0;
  }

  // The queue is empty. Retain any unwritten tail from this direct write rather
  // than dropping it on a short non-blocking write.
  size_t bytes = (size_t)samples * bytes_per_frame;
  ssize_t rc = write(fd, buf, bytes);
  if (rc > 0) {
    if ((size_t)rc < bytes)
      enqueue_pending_audio((const uint8_t *)buf + rc, bytes - (size_t)rc);
    return 0;
  }
  if (rc == 0 || errno == EAGAIN || errno == EWOULDBLOCK) {
    ++pending_audio_eagain_count;
    enqueue_pending_audio((const uint8_t *)buf, bytes);
    return 0;
  }
  if (errno == EINTR) {
    enqueue_pending_audio((const uint8_t *)buf, bytes);
    return 0;
  }
  if (errno == EPIPE) {
    debug(1, "audio pipe \"%s\": reader detached (EPIPE); will reconnect.", pipename);
    close_pipe();
    clear_pending_audio();
    return 0;
  }

  strerror_r(errno, errorstring, sizeof(errorstring));
  debug(1, "audio_pipe play: error %d writing to the pipe named \"%s\": \"%s\".", errno,
        pipename, errorstring);
  close_pipe();
  clear_pending_audio();
  return 0;
}

static void stop(void) {
  // Keep the long-lived writer, but never replay old-track PCM in a new session.
  clear_pending_audio();
}

static int init(int argc, char **argv) {
  //  debug(1, "pipe init");
  //  const char *str;
  //  int value;
  //  double dvalue;

  // set up default values first

  config.audio_backend_buffer_desired_length = 1.0;
  config.audio_backend_latency_offset = 0;

  // Retain the 5.0.4 configurable pipe format rather than assuming S32 output.
#ifdef CONFIG_AIRPLAY_2
  parse_audio_options("pipe", (1 << SPS_FORMAT_S32_LE), (1 << SPS_RATE_48000), (1 << 2));
#else
  parse_audio_options("pipe", (1 << SPS_FORMAT_S16_LE), (1 << SPS_RATE_44100), (1 << 2));
#endif

  if (config.cfg != NULL) {
    /* Get the Output Pipename. */
    const char *str;
    if (config_lookup_non_empty_string(config.cfg, "pipe.name", &str)) {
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
  clear_pending_audio();
}

static void help(void) {
  printf("    Provide the pipe's pathname. The default is \"%s\".\n", default_pipe_name);
}

static int32_t get_configuration(unsigned int channels, unsigned int rate, unsigned int format) {
  return search_for_suitable_configuration(channels, rate, format, NULL);
}

static int configure(int32_t requested_encoded_format, __attribute__((unused)) char **channel_map) {
  int response = 0;
  unsigned int bytes_per_sample =
      sps_format_sample_size(FORMAT_FROM_ENCODED_FORMAT(requested_encoded_format));
  if (bytes_per_sample == 0) {
    debug(1, "pipe: unknown output format.");
    bytes_per_sample = 4;
    response = EINVAL;
  }
  bytes_per_frame = bytes_per_sample * CHANNELS_FROM_ENCODED_FORMAT(requested_encoded_format);
  return response;
}

audio_output audio_pipe = {.name = "pipe",
                           .help = &help,
                           .init = &init,
                           .deinit = &deinit,
                           .get_configuration = &get_configuration,
                           .configure = &configure,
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
