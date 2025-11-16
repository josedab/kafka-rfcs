# Makefile for compiling eBPF programs
# This provides an alternative to Gradle for building eBPF programs

CC := clang
CFLAGS := -O2 -g -target bpf -D__TARGET_ARCH_x86
INCLUDES := -I/usr/include

SRC_DIR := src/main/c
BUILD_DIR := build/ebpf
RESOURCE_DIR := src/main/resources/ebpf-programs

# Find all C source files
SOURCES := $(wildcard $(SRC_DIR)/*.c)
OBJECTS := $(patsubst $(SRC_DIR)/%.c,$(BUILD_DIR)/%.o,$(SOURCES))

.PHONY: all clean install

all: $(OBJECTS)

$(BUILD_DIR)/%.o: $(SRC_DIR)/%.c
	@mkdir -p $(BUILD_DIR)
	$(CC) $(CFLAGS) $(INCLUDES) -c $< -o $@
	@echo "Compiled: $< -> $@"

install: all
	@mkdir -p $(RESOURCE_DIR)
	cp $(BUILD_DIR)/*.o $(RESOURCE_DIR)/
	@echo "Installed eBPF programs to $(RESOURCE_DIR)"

clean:
	rm -rf $(BUILD_DIR)
	@echo "Cleaned build directory"

help:
	@echo "Available targets:"
	@echo "  all      - Compile all eBPF programs (default)"
	@echo "  install  - Copy compiled programs to resources"
	@echo "  clean    - Remove build artifacts"
	@echo "  help     - Show this help message"
	@echo ""
	@echo "Requirements:"
	@echo "  - clang with BPF support"
	@echo "  - Linux kernel headers"
	@echo ""
	@echo "Install dependencies (Ubuntu/Debian):"
	@echo "  sudo apt-get install clang llvm linux-headers-\$$(uname -r)"
