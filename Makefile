CC      := cc
CFLAGS  := -Wall -Wextra -Wpedantic -O2 -std=c11 -pthread
LDFLAGS := -pthread
TARGET  := da
SRC     := main.c

PREFIX  ?= /usr/local

.PHONY: all clean

all: $(TARGET)

$(TARGET): $(SRC)
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

clean:
	rm -f $(TARGET)
