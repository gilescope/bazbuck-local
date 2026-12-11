/* Stand-in for the macOS SDK header zig does not ship. jemalloc includes it
 * unconditionally, but its configure finds syscall(2) unusable on macOS and
 * never calls it, so an empty header is enough. Cross-builds only. */
