CC      := cc
CFLAGS  := -Wall -Wextra -Wpedantic -O2 -std=c11 -pthread
LDFLAGS := -pthread
TARGET  := da
SRC     := main.c

PREFIX  ?= /usr/local

.PHONY: all clean install

all: $(TARGET)

$(TARGET): $(SRC)
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

install: $(TARGET)
	install -Dm755 $(TARGET) $(DESTDIR)$(PREFIX)/bin/$(TARGET)

clean:
	rm -f $(TARGET)
