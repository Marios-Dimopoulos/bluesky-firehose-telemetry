CC = aarch64-linux-gnu-gcc
SYSROOT ?= $(HOME)/sysroot

CFLAGS = -Wall -Wextra -O2 --sysroot=$(SYSROOT) \
         -I$(SYSROOT)/usr/local/include \
         -I$(SYSROOT)/usr/include

LDFLAGS = -L$(SYSROOT)/usr/local/lib \
          -L$(SYSROOT)/usr/lib/aarch64-linux-gnu \
          -Wl,-rpath-link,$(SYSROOT)/usr/local/lib \
          -Wl,-rpath-link,$(SYSROOT)/usr/lib/aarch64-linux-gnu \
          -lwebsockets -lpthread -lssl -lcrypto

all: telemetry

telemetry: main.c cJSON.c
	$(CC) $(CFLAGS) main.c cJSON.c -o telemetry $(LDFLAGS)

clean:
	rm -f telemetry metrics_log.txt