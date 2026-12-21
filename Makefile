CXX ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -Werror -pthread
SAN ?=

BIN := build/producer_consumer
SRC := src/main.cpp src/producer_consumer.cpp

all: $(BIN)

$(BIN): $(SRC) src/producer_consumer.h
	mkdir -p build
	$(CXX) $(CXXFLAGS) $(SAN) $(SRC) -o $@

test: $(BIN)
	bash tests/run_tests.sh $(BIN)

tsan:
	$(MAKE) clean
	$(MAKE) test SAN="-fsanitize=thread -g"

asan:
	$(MAKE) clean
	$(MAKE) test SAN="-fsanitize=address,undefined -g"

clean:
	rm -rf build

.PHONY: all test tsan asan clean
